#!/usr/bin/env bash
# Automated Client-Server vs. P2P scaling benchmark inside Linux network namespaces.
# Produces results/benchmark.csv (and optional .pcap captures via tcpdump).
set -euo pipefail

if [[ "${EUID:-$(id -u)}" -ne 0 ]]; then
  echo "ERROR: Please run as root (e.g. sudo $0)" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

MODE="all"              # cs | p2p | all
MIN_PEERS=1
MAX_PEERS=6
RUNS=1
FILE_MB=10
CHUNK_KB=256
SERVER_UP="10mbit"
SERVER_DOWN="100mbit"
PEER_UP="5mbit"
PEER_DOWN="20mbit"
RESULTS_DIR="${REPO_ROOT}/results"
CAPTURE_PCAP=0
SKIP_SETUP=0
WAIT_TIMEOUT=300

TRACKER_IP="10.0.0.10"
TRACKER_PORT=6881
SEED_IP="10.0.0.11"
CS_PORT=7000
SEED_PORT=6890
PEER_BASE_PORT=6900

usage() {
  cat <<EOF
Usage: sudo $0 [options]

Options:
  --mode cs|p2p|all   Experiment mode (default: ${MODE})
  --min-peers N       Minimum peer count N (default: ${MIN_PEERS})
  --max-peers N       Maximum peer count N (default: ${MAX_PEERS})
  --runs R            Repetitions per N (default: ${RUNS})
  --file-mb MB        Payload file size in MiB (default: ${FILE_MB})
  --chunk-kb KB       Chunk size in KiB (default: ${CHUNK_KB})
  --server-up RATE    Seeder/CS server upload cap u_s (default: ${SERVER_UP})
  --server-down RATE  Seeder/CS server download cap d_s (default: ${SERVER_DOWN})
  --peer-up RATE      Peer upload cap u_i (default: ${PEER_UP})
  --peer-down RATE    Peer download cap d_i (default: ${PEER_DOWN})
  --results-dir DIR   Output directory (default: ${RESULTS_DIR})
  --capture-pcap      Capture br-p2p traffic to <results-dir>/pcaps/*.pcap with tcpdump
  --skip-setup        Skip running netns_setup.sh (use existing namespaces/tc rules)
  -h, --help          Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)         MODE="$2"; shift 2 ;;
    --min-peers)    MIN_PEERS="$2"; shift 2 ;;
    --max-peers)    MAX_PEERS="$2"; shift 2 ;;
    --runs)         RUNS="$2"; shift 2 ;;
    --file-mb)      FILE_MB="$2"; shift 2 ;;
    --chunk-kb)     CHUNK_KB="$2"; shift 2 ;;
    --server-up)    SERVER_UP="$2"; shift 2 ;;
    --server-down)  SERVER_DOWN="$2"; shift 2 ;;
    --peer-up)      PEER_UP="$2"; shift 2 ;;
    --peer-down)    PEER_DOWN="$2"; shift 2 ;;
    --results-dir)  RESULTS_DIR="$2"; shift 2 ;;
    --capture-pcap) CAPTURE_PCAP=1; shift ;;
    --skip-setup)   SKIP_SETUP=1; shift ;;
    -h|--help)      usage; exit 0 ;;
    *)
      echo "ERROR: Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

case "$MODE" in
  cs|p2p|all) ;;
  *) echo "ERROR: --mode must be cs, p2p, or all" >&2; exit 1 ;;
esac

PYTHON_BIN="$(command -v python3 || true)"
if [[ -z "$PYTHON_BIN" ]]; then
  echo "ERROR: python3 is required." >&2
  exit 1
fi

if (( CAPTURE_PCAP == 1 )) && ! command -v tcpdump >/dev/null 2>&1; then
  echo "WARNING: --capture-pcap requested, but tcpdump is not installed. Disabling capture." >&2
  echo "         Install with: sudo apt-get install -y tcpdump" >&2
  CAPTURE_PCAP=0
fi

HAS_P2P_PEER=0
if [[ -f "${REPO_ROOT}/p2p/peer.py" ]]; then
  HAS_P2P_PEER=1
fi

if [[ "$MODE" == "p2p" && "$HAS_P2P_PEER" -eq 0 ]]; then
  echo "ERROR: p2p/peer.py not found yet. Merge Member A's branch before running --mode p2p." >&2
  exit 1
fi

BG_PIDS=()
cleanup() {
  for pid in "${BG_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  sleep 0.2
  for pid in "${BG_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  done
  BG_PIDS=()
}
trap cleanup EXIT INT TERM

stop_pids() {
  local pid
  for pid in "$@"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  sleep 0.3
  for pid in "$@"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  done
}

rate_to_mbps() {
  "$PYTHON_BIN" - "$1" <<'PY'
import re, sys
raw = sys.argv[1].strip().lower()
m = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*(gbit|mbit|kbit|bit)?", raw)
if not m:
    raise SystemExit(f"Unsupported rate: {raw}")
val = float(m.group(1))
unit = m.group(2) or "mbit"
scale = {"gbit": 1000.0, "mbit": 1.0, "kbit": 0.001, "bit": 1e-6}[unit]
print(f"{val * scale:.6f}")
PY
}

SERVER_UP_MBPS="$(rate_to_mbps "$SERVER_UP")"
PEER_UP_MBPS="$(rate_to_mbps "$PEER_UP")"
PEER_DOWN_MBPS="$(rate_to_mbps "$PEER_DOWN")"
FILE_SIZE_BYTES=$(( FILE_MB * 1024 * 1024 ))
CHUNK_SIZE_BYTES=$(( CHUNK_KB * 1024 ))

WORK_DIR="${RESULTS_DIR}/work"
LOG_DIR="${RESULTS_DIR}/logs"
PCAP_DIR="${RESULTS_DIR}/pcaps"
CSV_PATH="${RESULTS_DIR}/benchmark.csv"

mkdir -p "$WORK_DIR" "$LOG_DIR" "$PCAP_DIR"

if (( SKIP_SETUP == 0 )); then
  "$SCRIPT_DIR/netns_setup.sh" \
    --num-peers "$MAX_PEERS" \
    --server-up "$SERVER_UP" \
    --server-down "$SERVER_DOWN" \
    --peer-up "$PEER_UP" \
    --peer-down "$PEER_DOWN"
fi

PAYLOAD_PATH="${WORK_DIR}/payload_${FILE_MB}MiB.bin"
META_PATH="${WORK_DIR}/payload_${FILE_MB}MiB_${CHUNK_KB}KiB.meta.json"

if [[ ! -f "$PAYLOAD_PATH" || "$(stat -c%s "$PAYLOAD_PATH")" -ne "$FILE_SIZE_BYTES" ]]; then
  echo "[bench] Generating ${FILE_MB} MiB test payload at ${PAYLOAD_PATH}..."
  dd if=/dev/urandom of="$PAYLOAD_PATH" bs=1M count="$FILE_MB" status=none
fi

echo "[bench] Generating metainfo at ${META_PATH} (chunk=${CHUNK_KB} KiB)..."
PYTHONPATH="$REPO_ROOT" "$PYTHON_BIN" -m p2p make-meta \
  --file "$PAYLOAD_PATH" \
  --output "$META_PATH" \
  --tracker-url "http://${TRACKER_IP}:${TRACKER_PORT}" \
  --chunk-size "$CHUNK_SIZE_BYTES" >/dev/null

if [[ ! -f "$CSV_PATH" ]]; then
  echo "mode,num_peers,run,file_size_bytes,chunk_size_bytes,server_up_mbps,peer_up_mbps,peer_down_mbps,dist_time_sec,theory_time_sec,avg_peer_elapsed_sec,total_bytes_uploaded_by_peers,inter_peer_share_pct,all_sha1_ok" > "$CSV_PATH"
fi

start_pcap() {
  local pcap_file="$1"
  if (( CAPTURE_PCAP == 1 )); then
    tcpdump -i br-p2p -s "${PCAP_SNAPLEN:-512}" -w "$pcap_file" >/dev/null 2>&1 &
    local pid=$!
    BG_PIDS+=("$pid")
    sleep 0.3
    echo "$pid"
  else
    echo ""
  fi
}

aggregate_and_append() {
  local exp_mode="$1"
  local n_peers="$2"
  local run_idx="$3"
  local metrics_glob="$4"

  "$PYTHON_BIN" - "$exp_mode" "$n_peers" "$run_idx" "$FILE_SIZE_BYTES" "$CHUNK_SIZE_BYTES" \
    "$SERVER_UP_MBPS" "$PEER_UP_MBPS" "$PEER_DOWN_MBPS" "$CSV_PATH" "$metrics_glob" <<'PY'
import glob, json, sys

mode = sys.argv[1]
n_peers = int(sys.argv[2])
run_idx = int(sys.argv[3])
file_size = int(sys.argv[4])
chunk_size = int(sys.argv[5])
us_mbps = float(sys.argv[6])
ui_mbps = float(sys.argv[7])
di_mbps = float(sys.argv[8])
csv_path = sys.argv[9]
pattern = sys.argv[10]

files = sorted(glob.glob(pattern))
if len(files) != n_peers:
    raise SystemExit(f"Expected {n_peers} metrics files matching {pattern}, found {len(files)}")

records = [json.loads(open(p, encoding="utf-8").read()) for p in files]
min_start = min(r["start_ts"] for r in records)
max_end = max(r["end_ts"] for r in records)
dist_time = max(0.0, max_end - min_start)
avg_elapsed = sum(r["elapsed_sec"] for r in records) / len(records)
all_sha1_ok = all(bool(r["sha1_ok"]) for r in records)
total_uploaded = sum(int(r.get("bytes_uploaded", 0)) for r in records)

total_chunks = 0
non_seed_chunks = 0
for r in records:
    cbp = r.get("chunks_by_peer") or {}
    for src, cnt in cbp.items():
        cnt = int(cnt)
        total_chunks += cnt
        if src not in ("seeder", "cs-server"):
            non_seed_chunks += cnt
inter_peer_pct = (100.0 * non_seed_chunks / total_chunks) if total_chunks > 0 else 0.0

file_bits = file_size * 8.0
us_bps = us_mbps * 1e6
ui_bps = ui_mbps * 1e6
di_bps = di_mbps * 1e6

if mode == "cs":
    theory = max(n_peers * file_bits / us_bps, file_bits / di_bps)
else:
    theory = max(
        file_bits / us_bps,
        file_bits / di_bps,
        (n_peers * file_bits) / (us_bps + n_peers * ui_bps),
    )

row = (
    f"{mode},{n_peers},{run_idx},{file_size},{chunk_size},"
    f"{us_mbps:.3f},{ui_mbps:.3f},{di_mbps:.3f},"
    f"{dist_time:.4f},{theory:.4f},{avg_elapsed:.4f},"
    f"{total_uploaded},{inter_peer_pct:.2f},{all_sha1_ok}\n"
)
with open(csv_path, "a", encoding="utf-8", newline="\n") as f:
    f.write(row)

print(
    f"  -> {mode.upper():3s} N={n_peers} run={run_idx}: "
    f"dist={dist_time:.3f}s (theory={theory:.3f}s), "
    f"peer_share={inter_peer_pct:.1f}%, sha1_ok={all_sha1_ok}"
)
if not all_sha1_ok:
    raise SystemExit("ERROR: One or more peers failed SHA-1 verification!")
PY
}

run_cs_experiment() {
  local n_peers="$1"
  local run_idx="$2"
  local run_dir="${WORK_DIR}/cs_n${n_peers}_r${run_idx}"
  rm -rf "$run_dir"
  mkdir -p "$run_dir"

  echo "[bench] Running Client-Server (N=${n_peers}, run=${run_idx})..."
  local pcap_pid=""
  pcap_pid="$(start_pcap "${PCAP_DIR}/cs_n${n_peers}_r${run_idx}.pcap")"

  ip netns exec ns-seed env PYTHONPATH="$REPO_ROOT" \
    "$PYTHON_BIN" -m p2p cs-server \
    --file "$PAYLOAD_PATH" \
    --meta "$META_PATH" \
    --host "$SEED_IP" \
    --port "$CS_PORT" \
    >"${LOG_DIR}/cs_server_n${n_peers}_r${run_idx}.log" 2>&1 &
  local srv_pid=$!
  BG_PIDS+=("$srv_pid")
  sleep 0.5

  local client_pids=()
  for i in $(seq 1 "$n_peers"); do
    ip netns exec "ns-peer${i}" env PYTHONPATH="$REPO_ROOT" \
      "$PYTHON_BIN" -m p2p cs-client \
      --host "$SEED_IP" \
      --port "$CS_PORT" \
      --meta "$META_PATH" \
      --peer-id "peer-${i}" \
      --output "${run_dir}/peer-${i}.bin" \
      --metrics-out "${run_dir}/metrics_peer-${i}.json" \
      >"${LOG_DIR}/cs_client_n${n_peers}_r${run_idx}_p${i}.log" 2>&1 &
    local cpid=$!
    client_pids+=("$cpid")
    BG_PIDS+=("$cpid")
  done

  local failed=0
  for cpid in "${client_pids[@]}"; do
    if ! wait "$cpid"; then
      failed=1
    fi
  done

  stop_pids "$srv_pid" "$pcap_pid"
  BG_PIDS=()

  if (( failed != 0 )); then
    echo "ERROR: One or more CS clients exited with failure (see ${LOG_DIR})." >&2
    exit 1
  fi

  aggregate_and_append "cs" "$n_peers" "$run_idx" "${run_dir}/metrics_peer-*.json"
  rm -f "${run_dir}"/peer-*.bin
}

run_p2p_experiment() {
  local n_peers="$1"
  local run_idx="$2"
  local run_dir="${WORK_DIR}/p2p_n${n_peers}_r${run_idx}"
  rm -rf "$run_dir"
  mkdir -p "$run_dir"

  echo "[bench] Running P2P Swarm (N=${n_peers}, run=${run_idx})..."
  local pcap_pid=""
  pcap_pid="$(start_pcap "${PCAP_DIR}/p2p_n${n_peers}_r${run_idx}.pcap")"

  ip netns exec ns-tracker env PYTHONPATH="$REPO_ROOT" \
    "$PYTHON_BIN" -m p2p tracker \
    --host "$TRACKER_IP" \
    --port "$TRACKER_PORT" \
    >"${LOG_DIR}/tracker_n${n_peers}_r${run_idx}.log" 2>&1 &
  local tr_pid=$!
  BG_PIDS+=("$tr_pid")
  sleep 0.4

  ip netns exec ns-seed env PYTHONPATH="$REPO_ROOT" \
    "$PYTHON_BIN" -m p2p peer \
    --mode seeder \
    --meta "$META_PATH" \
    --file "$PAYLOAD_PATH" \
    --peer-id "seeder" \
    --host "$SEED_IP" \
    --port "$SEED_PORT" \
    >"${LOG_DIR}/seeder_n${n_peers}_r${run_idx}.log" 2>&1 &
  local seed_pid=$!
  BG_PIDS+=("$seed_pid")
  sleep 0.5

  local peer_pids=()
  for i in $(seq 1 "$n_peers"); do
    local peer_ip="10.0.0.$((100 + i))"
    local peer_port=$((PEER_BASE_PORT + i))
    ip netns exec "ns-peer${i}" env PYTHONPATH="$REPO_ROOT" \
      "$PYTHON_BIN" -m p2p peer \
      --mode leecher \
      --meta "$META_PATH" \
      --file "${run_dir}/peer-${i}.bin" \
      --peer-id "peer-${i}" \
      --host "$peer_ip" \
      --port "$peer_port" \
      --seed-until-stopped \
      --metrics-out "${run_dir}/metrics_peer-${i}.json" \
      >"${LOG_DIR}/p2p_peer_n${n_peers}_r${run_idx}_p${i}.log" 2>&1 &
    local ppid=$!
    peer_pids+=("$ppid")
    BG_PIDS+=("$ppid")
  done

  # Wait until all N leechers write their completion metrics JSON
  local ticks=0
  local max_ticks=$((WAIT_TIMEOUT * 4))
  while (( ticks < max_ticks )); do
    local done_count
    done_count=$(find "$run_dir" -maxdepth 1 -name 'metrics_peer-*.json' | wc -l)
    if (( done_count >= n_peers )); then
      break
    fi
    sleep 0.25
    ticks=$((ticks + 1))
  done

  stop_pids "${peer_pids[@]}" "$seed_pid" "$tr_pid" "$pcap_pid"
  BG_PIDS=()

  local final_count
  final_count=$(find "$run_dir" -maxdepth 1 -name 'metrics_peer-*.json' | wc -l)
  if (( final_count < n_peers )); then
    echo "ERROR: P2P timed out (${final_count}/${n_peers} peers finished; see ${LOG_DIR})." >&2
    exit 1
  fi

  aggregate_and_append "p2p" "$n_peers" "$run_idx" "${run_dir}/metrics_peer-*.json"
  rm -f "${run_dir}"/peer-*.bin
}

for r in $(seq 1 "$RUNS"); do
  for n in $(seq "$MIN_PEERS" "$MAX_PEERS"); do
    if [[ "$MODE" == "cs" || "$MODE" == "all" ]]; then
      run_cs_experiment "$n" "$r"
    fi
    if [[ "$MODE" == "p2p" || "$MODE" == "all" ]]; then
      if (( HAS_P2P_PEER == 1 )); then
        run_p2p_experiment "$n" "$r"
      elif (( r == 1 && n == MIN_PEERS )); then
        echo "[bench] Skipping P2P runs because p2p/peer.py is not yet present."
      fi
    fi
  done
done

echo ""
echo "[bench] Completed! Results saved to: ${CSV_PATH}"
if (( CAPTURE_PCAP == 1 )); then
  echo "[bench] Packet captures saved to:    ${PCAP_DIR}"
fi
