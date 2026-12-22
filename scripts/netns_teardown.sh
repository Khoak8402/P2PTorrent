#!/usr/bin/env bash
# Cleanly tear down P2PTorrent Linux network namespaces, veth pairs, and bridge.
set -euo pipefail

if [[ "${EUID:-$(id -u)}" -ne 0 ]]; then
  echo "ERROR: Please run as root (e.g. sudo $0)" >&2
  exit 1
fi

BRIDGE="br-p2p"

echo "[teardown] Removing P2PTorrent network namespaces..."
while IFS= read -r ns; do
  ns_name="${ns%% *}"
  case "$ns_name" in
    ns-tracker|ns-seed|ns-peer*)
      ip netns pids "$ns_name" 2>/dev/null | xargs -r kill -TERM 2>/dev/null || true
      sleep 0.1
      ip netns pids "$ns_name" 2>/dev/null | xargs -r kill -KILL 2>/dev/null || true
      ip netns del "$ns_name" 2>/dev/null || true
      echo "  deleted namespace: $ns_name"
      ;;
  esac
done < <(ip netns list 2>/dev/null || true)

echo "[teardown] Removing leftover veth interfaces..."
for dev in $(ip -o link show | awk -F': ' '{print $2}' | cut -d'@' -f1); do
  case "$dev" in
    vb-tr|vb-sd|vb-p*)
      ip link del "$dev" 2>/dev/null || true
      echo "  deleted link: $dev"
      ;;
  esac
done

if ip link show "$BRIDGE" >/dev/null 2>&1; then
  ip link set "$BRIDGE" down 2>/dev/null || true
  ip link del "$BRIDGE" type bridge 2>/dev/null || true
  echo "  deleted bridge: $BRIDGE"
fi

echo "[teardown] Done."
