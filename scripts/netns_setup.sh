#!/usr/bin/env bash
# Set up isolated Linux network namespaces, veth pairs, bridge (br-p2p),
# and tc egress bandwidth shaping matching DESIGN.md.
#
# Topology:
#   Host bridge: br-p2p (10.0.0.1/24)
#   ns-tracker : eth0 = 10.0.0.10/24  (vb-tr, unlimited)
#   ns-seed    : eth0 = 10.0.0.11/24  (egress u_s = SERVER_UP, vb-sd egress d_s = SERVER_DOWN)
#   ns-peerK   : eth0 = 10.0.0.(100+K)/24 (egress u_i = PEER_UP, vb-pK egress d_i = PEER_DOWN)
set -euo pipefail

if [[ "${EUID:-$(id -u)}" -ne 0 ]]; then
  echo "ERROR: Please run as root (e.g. sudo $0)" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

NUM_PEERS="${NUM_PEERS:-6}"
SERVER_UP="${SERVER_UP:-10mbit}"
SERVER_DOWN="${SERVER_DOWN:-100mbit}"
PEER_UP="${PEER_UP:-5mbit}"
PEER_DOWN="${PEER_DOWN:-20mbit}"
TBF_BURST="${TBF_BURST:-64kb}"
TBF_LATENCY="${TBF_LATENCY:-100ms}"
NETEM_DELAY="${NETEM_DELAY:-}"
BRIDGE="br-p2p"

usage() {
  cat <<EOF
Usage: sudo $0 [options]

Options:
  --num-peers N       Number of peer namespaces ns-peer1..N (default: ${NUM_PEERS})
  --server-up RATE    Seeder/CS server upload cap u_s (default: ${SERVER_UP})
  --server-down RATE  Seeder/CS server download cap d_s (default: ${SERVER_DOWN})
  --peer-up RATE      Each peer upload cap u_i (default: ${PEER_UP})
  --peer-down RATE    Each peer download cap d_i (default: ${PEER_DOWN})
  --burst SIZE        tc tbf burst size (default: ${TBF_BURST})
  --latency TIME      tc tbf max queue latency (default: ${TBF_LATENCY})
  --delay TIME        Optional netem delay per link, e.g. 5ms (default: none)
  -h, --help          Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --num-peers)   NUM_PEERS="$2"; shift 2 ;;
    --server-up)   SERVER_UP="$2"; shift 2 ;;
    --server-down) SERVER_DOWN="$2"; shift 2 ;;
    --peer-up)     PEER_UP="$2"; shift 2 ;;
    --peer-down)   PEER_DOWN="$2"; shift 2 ;;
    --burst)       TBF_BURST="$2"; shift 2 ;;
    --latency)     TBF_LATENCY="$2"; shift 2 ;;
    --delay)       NETEM_DELAY="$2"; shift 2 ;;
    -h|--help)     usage; exit 0 ;;
    *)
      echo "ERROR: Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if ! [[ "$NUM_PEERS" =~ ^[0-9]+$ ]] || (( NUM_PEERS < 1 || NUM_PEERS > 50 )); then
  echo "ERROR: --num-peers must be an integer between 1 and 50" >&2
  exit 1
fi

command -v ip >/dev/null 2>&1 || { echo "ERROR: iproute2 ('ip') is required." >&2; exit 1; }
command -v tc >/dev/null 2>&1 || { echo "ERROR: iproute2 ('tc') is required." >&2; exit 1; }

HAS_ETHTOOL=0
if command -v ethtool >/dev/null 2>&1; then
  HAS_ETHTOOL=1
else
  echo "WARNING: ethtool not found; skipping tso/gso/gro offload disable." >&2
  echo "         Install with: sudo apt-get install -y ethtool" >&2
fi

# Ensure clean slate
"$SCRIPT_DIR/netns_teardown.sh"

# Prevent iptables bridge netfilter from blocking inter-namespace traffic if enabled
if [[ -w /proc/sys/net/bridge/bridge-nf-call-iptables ]]; then
  sysctl -q -w net.bridge.bridge-nf-call-iptables=0 || true
fi

echo "[setup] Creating Linux bridge ${BRIDGE} (10.0.0.1/24)..."
ip link add name "$BRIDGE" type bridge
ip addr add 10.0.0.1/24 dev "$BRIDGE"
ip link set "$BRIDGE" up

disable_offloads() {
  local ns="$1"
  local dev="$2"
  if (( HAS_ETHTOOL == 1 )); then
    if [[ -z "$ns" ]]; then
      ethtool -K "$dev" tso off gso off gro off >/dev/null 2>&1 || true
    else
      ip netns exec "$ns" ethtool -K "$dev" tso off gso off gro off >/dev/null 2>&1 || true
    fi
  fi
}

apply_tc() {
  local ns="$1"
  local dev="$2"
  local rate="$3"

  if [[ "$rate" == "none" || -z "$rate" ]]; then
    return 0
  fi

  if [[ -z "$ns" ]]; then
    tc qdisc replace dev "$dev" root handle 1: tbf rate "$rate" burst "$TBF_BURST" latency "$TBF_LATENCY"
    if [[ -n "$NETEM_DELAY" ]]; then
      tc qdisc add dev "$dev" parent 1:1 handle 10: netem delay "$NETEM_DELAY"
    fi
  else
    ip netns exec "$ns" tc qdisc replace dev "$dev" root handle 1: tbf rate "$rate" burst "$TBF_BURST" latency "$TBF_LATENCY"
    if [[ -n "$NETEM_DELAY" ]]; then
      ip netns exec "$ns" tc qdisc add dev "$dev" parent 1:1 handle 10: netem delay "$NETEM_DELAY"
    fi
  fi
}

create_node() {
  local ns="$1"
  local veth_host="$2"
  local ip_cidr="$3"
  local up_rate="$4"
  local down_rate="$5"

  ip netns add "$ns"
  ip link add "$veth_host" type veth peer name eth0 netns "$ns"
  ip link set "$veth_host" master "$BRIDGE"
  ip link set "$veth_host" up

  ip -n "$ns" link set lo up
  ip -n "$ns" addr add "$ip_cidr" dev eth0
  ip -n "$ns" link set eth0 up

  disable_offloads "" "$veth_host"
  disable_offloads "$ns" eth0

  apply_tc "$ns" eth0 "$up_rate"
  apply_tc "" "$veth_host" "$down_rate"
}

echo "[setup] Creating namespaces and tc qdiscs..."
create_node "ns-tracker" "vb-tr" "10.0.0.10/24" "none" "none"
create_node "ns-seed"    "vb-sd" "10.0.0.11/24" "$SERVER_UP" "$SERVER_DOWN"

for i in $(seq 1 "$NUM_PEERS"); do
  peer_ip="10.0.0.$((100 + i))/24"
  create_node "ns-peer${i}" "vb-p${i}" "$peer_ip" "$PEER_UP" "$PEER_DOWN"
done

echo "[setup] Verifying connectivity from ns-peer1..."
ip netns exec ns-peer1 ping -c 1 -W 2 10.0.0.10 >/dev/null
ip netns exec ns-peer1 ping -c 1 -W 2 10.0.0.11 >/dev/null
if (( NUM_PEERS >= 2 )); then
  ip netns exec ns-peer1 ping -c 1 -W 2 10.0.0.102 >/dev/null
fi

echo ""
echo "[setup] Topology ready:"
printf "  %-12s %-8s %-14s %-12s %-12s\n" "Namespace" "Veth" "IP" "Upload(u)" "Download(d)"
printf "  %-12s %-8s %-14s %-12s %-12s\n" "ns-tracker" "vb-tr" "10.0.0.10/24" "unlimited" "unlimited"
printf "  %-12s %-8s %-14s %-12s %-12s\n" "ns-seed"    "vb-sd" "10.0.0.11/24" "$SERVER_UP" "$SERVER_DOWN"
for i in $(seq 1 "$NUM_PEERS"); do
  printf "  %-12s %-8s %-14s %-12s %-12s\n" "ns-peer${i}" "vb-p${i}" "10.0.0.$((100 + i))/24" "$PEER_UP" "$PEER_DOWN"
done
echo ""
echo "[setup] Sample tc qdisc (ns-seed eth0):"
ip netns exec ns-seed tc qdisc show dev eth0
echo "[setup] Sample tc qdisc (ns-peer1 eth0 / vb-p1):"
ip netns exec ns-peer1 tc qdisc show dev eth0
tc qdisc show dev vb-p1
