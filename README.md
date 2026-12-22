# P2PTorrent

A lightweight, BitTorrent-inspired peer-to-peer (P2P) file-sharing application and Client-Server baseline built in Python 3 (standard library only for all core networking), designed for Computer Networks (IT3080E – Topic #6).

It splits files into SHA-1-hashed chunks, downloads in parallel from multiple peers using **Rarest-First** piece selection and **Tit-for-Tat + Optimistic Unchoking**, runs 4–6 isolated peers in Linux network namespaces (`ip netns`) with `tc`-enforced bandwidth caps, captures `.pcap` traces, and compares empirical scaling against Kurose & Ross (8th ed., §2.5) theoretical bounds.

---

## Repository Layout

```text
P2PTorrent/
├── p2p/
│   ├── __init__.py
│   ├── __main__.py         # `python3 -m p2p ...`
│   ├── cli.py              # Unified CLI subcommands
│   ├── metainfo.py         # Chunk splitting, SHA-1 hashes, .meta.json (Contract 1)
│   ├── storage.py          # PieceStore: random-access chunk I/O, SHA-1 verify, bitfields (Contract 4)
│   ├── tracker.py          # ThreadingHTTPServer JSON tracker: /announce, /status, /peers (Contract 2)
│   ├── protocol.py         # Length-prefixed TCP peer wire framing & codecs (Contract 3)
│   ├── algorithms.py       # Rarest-First, Tit-for-Tat, Kurose & Ross §2.5 bounds (Contract 4)
│   ├── peer.py             # Asyncio BitTorrent-inspired peer node (seeder & leecher)
│   ├── cs_server.py        # Concurrent TCP Client-Server baseline uploader
│   └── cs_client.py        # TCP Client-Server baseline downloader & Contract 5 metrics
├── scripts/
│   ├── netns_setup.sh      # Bridge br-p2p, namespaces ns-tracker/ns-seed/ns-peer1..N, tc tbf caps
│   ├── netns_teardown.sh   # Clean removal of namespaces, veth pairs, and bridge
│   ├── run_benchmark.sh    # Automated N=1..6 CS vs. P2P benchmark -> CSV (+ optional tcpdump .pcap)
│   └── plot_results.py     # Markdown comparison table & matplotlib scaling chart
├── tests/
│   ├── test_metainfo_storage.py
│   ├── test_tracker.py
│   ├── test_cs_baseline.py
│   ├── test_algorithms.py
│   └── test_integration.py # 6-peer loopback swarm & corrupt-chunk rejection tests
├── DESIGN.md               # Architecture & 5 shared contracts
└── WORK_DISTRIBUTION.md    # 2-member task split & milestones
```

---

## Quick Start (Local Unit & Swarm Tests — Windows or Linux)

Requires **Python 3.10+** (no third-party packages required to run the code or tests).

```bash
# Run all 32 unit + multi-peer loopback integration tests
python3 -m unittest discover -s tests -v

# View theoretical Kurose & Ross §2.5 bounds for the default experiment
python3 -m p2p theory --max-peers 6
```

---

## CLI Reference

```bash
# 1. Generate .meta.json (256 KiB chunks + per-chunk SHA-1 + info_hash)
python3 -m p2p make-meta --file payload.bin --output payload.meta.json \
  --tracker-url http://10.0.0.10:6881 --chunk-size 262144

# 2. Start HTTP JSON Tracker
python3 -m p2p tracker --host 0.0.0.0 --port 6881

# 3. Start P2P Seeder & Leecher
python3 -m p2p peer --mode seeder  --meta payload.meta.json --file payload.bin \
  --peer-id seeder --host 10.0.0.11 --port 6890

python3 -m p2p peer --mode leecher --meta payload.meta.json --file out_p1.bin \
  --peer-id peer-1 --host 10.0.0.101 --port 6901 --seed-until-stopped \
  --metrics-out metrics_p1.json

# 4. Client-Server Baseline
python3 -m p2p cs-server --file payload.bin --meta payload.meta.json --host 10.0.0.11 --port 7000
python3 -m p2p cs-client --host 10.0.0.11 --port 7000 --meta payload.meta.json \
  --peer-id peer-1 --output out_cs1.bin --metrics-out metrics_cs1.json

# 5. Verify downloaded file SHA-1 against .meta.json
python3 -m p2p verify --file out_p1.bin --meta payload.meta.json
```

Inspect tracker state at any time:
```bash
curl http://10.0.0.10:6881/status
curl "http://10.0.0.10:6881/peers?info_hash=<INFO_HASH>"
```

---

## Linux VM Testbed (`ip netns` + `tc`) & Scaling Benchmarks

> **Environment note:** Run the namespace & `tc` experiments inside a standard Linux machine or VirtualBox Ubuntu VM (Ubuntu 22.04/24.04 LTS). Default WSL2 kernels omit `tc tbf` qdisc support.

### 1. Install Prerequisites (Ubuntu/Debian)
```bash
sudo apt-get update
sudo apt-get install -y git python3 iproute2 ethtool tcpdump python3-matplotlib
chmod +x scripts/*.sh
```

### 2. Run Automated Client-Server vs. P2P Benchmark ($N = 1..6$) + `.pcap` Capture
```bash
sudo ./scripts/run_benchmark.sh \
  --mode all \
  --min-peers 1 \
  --max-peers 6 \
  --runs 1 \
  --file-mb 10 \
  --chunk-kb 256 \
  --server-up 10mbit \
  --server-down 100mbit \
  --peer-up 5mbit \
  --peer-down 20mbit \
  --capture-pcap
```

Outputs generated under `results/`:
- `results/benchmark.csv` — Empirical distribution times ($D = \max_i t_{\text{end},i} - \min_i t_{\text{start},i}$), Kurose & Ross theoretical bounds, inter-peer chunk sharing %, and SHA-1 verification status.
- `results/pcaps/cs_n<N>_r<R>.pcap` and `results/pcaps/p2p_n<N>_r<R>.pcap` — Packet captures on `br-p2p` for Wireshark analysis.
- `results/logs/*.log` — Per-peer logs showing `UNCHOKE`/`CHOKE` Tit-for-Tat transitions and chunk source breakdowns.

### 3. Generate Report Table & Plot
```bash
python3 scripts/plot_results.py --csv results/benchmark.csv --out results/scaling_comparison.png
```

### 4. Tear Down Namespaces When Finished
```bash
sudo ./scripts/netns_teardown.sh
```

---

## Live Demo & Wireshark `.pcap` Checklist

1. **Show Topology & `tc` Caps:**
   ```bash
   sudo ./scripts/netns_setup.sh --num-peers 6
   ip netns list
   sudo ip netns exec ns-seed tc qdisc show dev eth0
   sudo ip netns exec ns-peer1 tc qdisc show dev eth0
   tc qdisc show dev vb-p1
   ```
2. **Demonstrate Corrupt Chunk Rejection (SHA-1 Integrity):**
   Pass `--corrupt-once-chunk 3` to the seeder and observe the leecher log `rejected corrupt chunk 3 from seeder`, re-request it, and pass full-file `sha1_ok: true`.
3. **Inspect `.pcap` in Wireshark:**
   - Filter `http` (`tcp.port == 6881`) → verify `POST /announce` JSON requests/responses and confirm **no file chunks traverse the tracker**.
   - Filter `tcp.port >= 6890` → inspect peer-to-peer TCP flows between `10.0.0.101–10.0.0.106` (proving leechers exchange chunks directly with each other, unlike Client-Server where all traffic originates from `10.0.0.11:7000`).
