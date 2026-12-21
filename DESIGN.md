# P2PTorrent — Project Architecture & Technical Blueprint

## 1. Project Goal & Requirements

### Core Goal
Build a lightweight, BitTorrent-inspired peer-to-peer (P2P) file-sharing application in Python 3, deploy 4–6 peers in isolated Linux network namespaces (inside a VirtualBox Linux VM) with `tc`-enforced bandwidth limits, and empirically demonstrate why **P2P file distribution scales better than Client-Server** as the number of peers grows—matching the theoretical model in Kurose & Ross, *Computer Networking: A Top-Down Approach*, 8th ed., Section 2.5.

### Functional Requirements
1. **File Chunking & Metadata (`.meta.json`)**
   - Split a target file of size $F$ into fixed-size chunks (default: 256 KiB).
   - Compute a **SHA-1 hash** for every chunk, a full-file SHA-1 hash, and an `info_hash` identifying the swarm.
2. **Tracker**
   - Accept peer registrations (`POST /announce`) with peer ID, IP, port, and completion status.
   - Maintain the active peer list per `info_hash` and return other active peers so newcomers can join the swarm.
   - Never transfer file chunks through the tracker.
3. **P2P Peers (Seeder & Leechers)**
   - Connect to multiple peers concurrently over TCP and exchange chunk availability (`BITFIELD` and `HAVE`).
   - Download different chunks **in parallel** from multiple peers.
   - Verify every received chunk against its expected SHA-1 hash before saving it and advertising it to others (reject and re-request corrupt chunks).
   - Implement **Rarest-First** piece selection to decide which chunk to request next.
   - Implement **Tit-for-Tat** choking/unchoking (plus **optimistic unchoking**) to decide which peers to upload to.
   - Continue uploading (seeding) verified chunks to other peers while the swarm is still downloading.
4. **Client-Server Baseline**
   - A single server serving the exact same file concurrently to $N$ clients over TCP, with SHA-1 verification, for an apples-to-apples comparison against P2P.

### Experimental & Evaluation Requirements
1. **Isolated Multi-Peer Deployment:** Run 4–6 peers (plus tracker and initial seeder) inside separate Linux network namespaces (`ip netns`) connected via `veth` pairs and a Linux bridge.
2. **Controlled Bandwidth Limits (`tc`):** Cap server upload rate $u_s$ and each peer's upload ($u_i$) and download ($d_i$) rates using Linux Traffic Control (`tc`).
3. **Scaling Comparison:** Measure total distribution time (time until *all* $N$ peers hold a verified copy) for both Client-Server and P2P as $N$ grows ($N = 1, 2, 3, 4, 5, 6$), and compare empirical results against Kurose & Ross §2.5 theoretical lower bounds.

### Environment & Constraints
- **Language:** Python 3 (`asyncio` / sockets, standard library only for core networking).
- **Testbed:** Linux VM in VirtualBox (`iproute2` for `ip netns` and `tc`, plus `ethtool`).

---

## 2. Key Computer Network Foundations

### A. Client-Server vs. P2P File Distribution (Kurose & Ross §2.5)
For distributing a file of size $F$ (bits) from one server (upload rate $u_s$) to $N$ peers (each with upload rate $u_i$ and download rate $d_i$, where $d_{\min} = \min_i d_i$):

- **Client-Server:** The server must transmit $N$ copies, so distribution time grows linearly with $N$:
  $$D_{\text{CS}} \ge \max\!\left(\frac{N F}{u_s},\; \frac{F}{d_{\min}}\right)$$
- **P2P:** Each peer redistributes chunks it has already received, adding its upload capacity $u_i$ to the swarm:
  $$D_{\text{P2P}} \ge \max\!\left(\frac{F}{u_s},\; \frac{F}{d_{\min}},\; \frac{N F}{u_s + \sum_{i=1}^N u_i}\right)$$
  When all peers have upload rate $u$, the third term approaches $F/u$ as $N \to \infty$ (self-scalability).

### B. BitTorrent Mechanics (BEP 3)
- **Swarm & Tracker:** Peers sharing the same `info_hash` form a swarm; the tracker acts strictly as a rendezvous/phonebook service.
- **Chunks & SHA-1 Integrity:** Splitting files into fixed-size chunks lets peers upload before finishing the whole file. Per-chunk SHA-1 checks protect against corruption from untrusted peers.
- **Peer Wire State Machine:** Each TCP link tracks 4 flags: `am_choking`, `am_interested`, `peer_choking`, `peer_interested`. Data (`PIECE`) flows only when the sender is unchoked and the receiver is interested.
- **Rarest-First Selection:** Peers track neighbor availability via `BITFIELD` and `HAVE`, requesting the chunk held by the fewest neighbors (random tie-breaking at startup so peers pull different chunks from the initial seeder).
- **Tit-for-Tat & Optimistic Unchoking:** Each peer periodically unchokes the top $K$ interested peers delivering the highest download rate to it. Every 3rd cycle, it optimistically unchokes 1 random choked, interested peer so newcomers can bootstrap and faster partners can be discovered.

### C. Transport & Framing (TCP)
- TCP is a byte stream, not message-based, so the application protocol uses **length-prefixed framing** (`[length][type][payload]`).
- Non-blocking `asyncio` I/O and request pipelining keep TCP links saturated across multiple peers.

### D. Linux Network Virtualization & Traffic Control (`ip netns` & `man tc`)
- **`ip netns`:** Isolates each peer's network stack (interfaces, IP, routing, sockets) inside a single Linux VM.
- **`veth` pairs & bridge (`br-p2p`):** Connects each peer namespace (`eth0`) to a shared virtual switch in the root namespace.
- **Egress `tc` shaping (`tbf` / `netem`):**
  - `tc` on `eth0` *inside* `ns-peerK` caps that peer's **upload** rate ($u_i$).
  - `tc` on the bridge-side `veth` (`vb-pK`) caps that peer's **download** rate ($d_i$).
  - Disable offloading (`ethtool -K ... tso off gso off gro off`) to avoid GSO packet drops under `tc tbf`.

### References
1. Kurose & Ross, *Computer Networking: A Top-Down Approach*, 8th ed., Section 2.5
2. BEP 3: The BitTorrent Protocol Specification
3. `man tc`

---

## 3. High-Level System Architecture

### A. Application Components
```text
                    HTTP/JSON (/announce, /status)
           +-----------------------------------------------+
           |                   Tracker                     |
           |  (In-memory swarm registry; NO file chunks)   |
           +-----------------------------------------------+
               ^                   ^                   ^
               |                   |                   |
         +----------+   TCP Wire   +----------+   TCP  +----------+
         |  Seeder  | <==========> |  Peer 1  | <====> |  Peer 2  | ... Peer N
         | (100% F) |  chunks +    | (Leecher)|        | (Leecher)|
         +----------+  bitfield/   +----------+        +----------+
                       have/choke

   Baseline (Control Experiment, run separately on the exact same topology):
         +----------+   TCP Stream +----------+
         |CS Server | ===========> |CS Client1| ... CS Client N
         +----------+              +----------+
```

### B. Linux Network Namespace & `tc` Topology (VirtualBox Linux VM)
```text
                         Host Root Namespace
                    +---------------------------+
                    |    Linux Bridge: br-p2p   |
                    |        10.0.0.1/24        |
                    +---------------------------+
                     /            |            \
         [vb-tr]               [vb-sd]            [vb-p1 .. vb-p6]
       (no limit)          tc egress = d_s       tc egress = d_i (peer DOWN)
           |                      |                       |
   +---------------+      +---------------+       +---------------+
   |  ns-tracker   |      |    ns-seed    |       |  ns-peer1..6  |
   | eth0          |      | eth0          |       | eth0          |
   | 10.0.0.10/24  |      | 10.0.0.11/24  |       | 10.0.0.10i/24 |
   +---------------+      | tc egress=u_s |       | tc egress=u_i |
                          +---------------+       +---------------+
```
- Every `veth` interface name stays $\le 15$ characters (`IFNAMSIZ` limit).
- Both `vb-*` and namespace `eth0` disable `tso`, `gso`, and `gro` when `ethtool` is available.

---

## 4. Planned Repository Layout

```text
P2PTorrent/
├── p2p/
│   ├── __init__.py
│   ├── __main__.py         # Enables `python3 -m p2p ...`
│   ├── cli.py              # Unified CLI subcommands
│   ├── metainfo.py         # Chunk splitting, SHA-1 hashes, .meta.json I/O
│   ├── storage.py          # PieceStore (disk I/O, SHA-1 verify, bitfield)
│   ├── protocol.py         # TCP length-prefixed framing & message codecs
│   ├── algorithms.py       # Rarest-First, Tit-for-Tat, Kurose & Ross bounds
│   ├── tracker.py          # Stdlib ThreadingHTTPServer JSON tracker
│   ├── peer.py             # Asyncio BitTorrent-inspired peer node
│   ├── cs_server.py        # Client-Server baseline uploader
│   └── cs_client.py        # Client-Server baseline downloader
├── scripts/
│   ├── netns_setup.sh      # Creates bridge, namespaces, veth pairs, tc qdiscs
│   ├── netns_teardown.sh   # Cleanly removes namespaces, veth pairs, bridge
│   └── run_benchmark.sh    # Automates N=1..6 CS vs P2P runs -> CSV
├── tests/
│   ├── test_metainfo_storage.py
│   ├── test_algorithms.py
│   └── test_integration.py
├── results/                # Benchmark CSVs & optional plots (gitignored)
├── DESIGN.md               # This blueprint
├── WORK_DISTRIBUTION.md    # 2-member task split & milestones
└── README.md               # Setup, usage, and demo guide
```

---

## 5. Shared Contracts (Interface Agreement)

Locking these 5 contracts lets both team members build in parallel without integration mismatches.

### Contract 1: Metainfo File (`.meta.json`)
```json
{
  "file_name": "payload.bin",
  "file_size": 10485760,
  "chunk_size": 262144,
  "chunk_hashes": ["<40-char lowercase hex sha1>", "..."],
  "file_sha1": "<full-file sha1>",
  "info_hash": "<sha1 of canonical JSON of {file_name, file_size, chunk_size, chunk_hashes}>",
  "tracker_url": "http://10.0.0.10:6881"
}
```

### Contract 2: Tracker HTTP JSON API
- **`POST /announce`**
  - Request JSON:
    ```json
    {
      "info_hash": "...",
      "peer_id": "peer-1",
      "ip": "10.0.0.101",
      "port": 6901,
      "event": "started | completed | stopped | \"\"",
      "downloaded": 0,
      "uploaded": 0,
      "left": 10485760
    }
    ```
    *(If `ip` is empty or `0.0.0.0`, the tracker uses the TCP client socket IP.)*
  - Response JSON:
    ```json
    {
      "interval": 3,
      "complete": 1,
      "incomplete": 5,
      "peers": [
        {"peer_id": "seeder", "ip": "10.0.0.11", "port": 6890, "completed": true}
      ]
    }
    ```
- **`GET /status`** — Returns active swarms with `total_peers`, `complete`, `incomplete`.
- **`GET /peers?info_hash=<hex>`** — Returns active peer records for debugging.

### Contract 3: Peer Wire Protocol (over TCP)
Uniform length-prefixed binary framing (no base64 overhead on chunks):
```text
+-----------------------+------------------+-------------------+
| length (4B, uint32 BE)| type (1B, uint8) | payload (len - 1) |
+-----------------------+------------------+-------------------+
```

| ID | Message | Payload | Purpose |
|---:|---|---|---|
| `0` | `KEEPALIVE` | *(empty)* | Keep idle TCP link alive |
| `1` | `CHOKE` | *(empty)* | Stop uploading to remote peer |
| `2` | `UNCHOKE` | *(empty)* | Allow remote peer to request chunks |
| `3` | `INTERESTED` | *(empty)* | Remote peer has chunks we need |
| `4` | `NOT_INTERESTED` | *(empty)* | Remote peer has nothing we need |
| `5` | `HAVE` | `uint32 chunk_index` | Broadcast newly verified chunk |
| `6` | `BITFIELD` | MSB-first packed bits | Initial chunk ownership map |
| `7` | `REQUEST` | `uint32 chunk_index` | Ask unchoked peer for a chunk |
| `8` | `PIECE` | `uint32 chunk_index` + raw bytes | Deliver chunk bytes |
| `9` | `CANCEL` | `uint32 chunk_index` | Optional endgame cancellation |
| `10` | `HANDSHAKE` | UTF-8 JSON `{protocol, info_hash, peer_id, listen_port}` | First message on every TCP connection |

### Contract 4: Python Module Boundaries
- **`PieceStore` (`p2p/storage.py`)**:
  - `read_chunk(index: int) -> bytes`
  - `write_chunk(index: int, data: bytes) -> bool` *(returns `False` and rejects if length or SHA-1 mismatches)*
  - `bitfield_bytes() -> bytes`
  - `is_complete() -> bool`
  - `verify_full_file() -> bool`
  - `close() -> None`
- **`p2p/algorithms.py` (pure, unit-testable functions)**:
  - `select_rarest_chunk(have, remote_bitfield, all_peer_bitfields, in_flight, rng=None, allow_endgame=False) -> int | None`
  - `compute_unchoke_set(peers, is_seeder, regular_slots=3, current_optimistic=None, rotate_optimistic=False, rng=None) -> tuple[set[str], str | None]`
  - `kurose_ross_bounds(file_size_bytes, num_peers, server_up_bps, peer_up_bps, peer_down_bps) -> tuple[float, float]`

### Contract 5: Common Metrics Output (`.json`)
Both P2P leechers and Client-Server clients write a JSON file atomically (`tmp` → `os.replace`) upon completion:
```json
{
  "peer_id": "peer-1",
  "file_size": 10485760,
  "start_ts": 1700000000.12,
  "end_ts": 1700000014.85,
  "elapsed_sec": 14.73,
  "sha1_ok": true,
  "bytes_downloaded": 10485760,
  "bytes_uploaded": 7864320,
  "corrupt_chunks": 0,
  "chunks_by_peer": {"seeder": 12, "peer-2": 10, "peer-3": 18}
}
```
This lets `run_benchmark.sh` compute exact swarm distribution time $D = \max_i(\text{end\_ts}_i) - \min_i(\text{start\_ts}_i)$ and inter-peer chunk sharing ratio.

---

## 6. Key Design Decisions & Pitfalls Handled Upfront

1. **Rarest-First + Random Tie-Breaking:** At $t = 0$, only the seeder has chunks (all rarity = 1). Random tie-breaking forces peers to download *different* initial chunks so they immediately have unique pieces to trade with each other.
2. **Tit-for-Tat & Seeder Unchoking:**
   - Leechers rank interested neighbors by rolling-window **download rate** (bytes/sec received from them).
   - Seeders rank interested neighbors by **upload rate** + random tie-break.
   - Default `3` regular slots + `1` optimistic slot = `4` unchoked peers (BEP 3 standard), with configurable `--rechoke-interval` (e.g., `1–2 s`) and `--optimistic-interval` (e.g., `3–6 s`, keeping BEP 3's 1:3 ratio while fitting 15–60 s lab experiments).
   - **Immediate unchoke when slots are free:** If a peer receives `INTERESTED` and fewer than `regular + 1` peers are currently unchoked, unchoke immediately instead of stalling until the next rechoke tick.
3. **Pipelining & Endgame:** Allow `2` chunks in flight per unchoked peer to keep TCP pipes full. Release in-flight entries immediately on `CHOKE`, disconnect, or request timeout, and allow duplicate requests on the last $\le 2$ chunks (endgame) so one slow peer cannot stall completion.
4. **Simultaneous Dial Tie-Breaking:** If Peer A and Peer B connect to each other at the same time, both deterministically keep the connection initiated by the lexicographically smaller `peer_id` and close the duplicate.
5. **Post-Completion Seeding (`--seed-until-stopped`):** When a leecher finishes, it writes its metrics file immediately (recording its exact finish time) and **keeps seeding** until the benchmark script sees all $N$ peers finish and sends `SIGTERM`. Otherwise early finishers would leave the swarm and degrade remaining peers.

---

## 7. Experiment Blueprint

### Default Parameters
- **File size ($F$):** `10 MiB` (`10,485,760` bytes $\approx 83.89\text{ Mbit}$)
- **Chunk size:** `256 KiB` (`262,144` bytes) → `40` chunks
- **Bandwidth limits (`tc`):**
  - Seeder / CS Server: $u_s = 10\text{ Mbit/s}$, $d_s = 100\text{ Mbit/s}$
  - Each Peer ($1..N$): $u_i = 5\text{ Mbit/s}$, $d_i = 20\text{ Mbit/s}$
- **Swarm sizes tested:** $N \in \{1, 2, 3, 4, 5, 6\}$

### Theoretical Bounds (Kurose & Ross §2.5)

| $N$ Peers | $D_{\text{CS}}$ Theory (s) | $D_{\text{P2P}}$ Theory (s) | Theoretical Speedup |
|---:|---:|---:|---:|
| 1 | 8.39 | 8.39 | 1.00× |
| 2 | 16.78 | 8.39 | 2.00× |
| 3 | 25.17 | 10.07 | 2.50× |
| 4 | 33.55 | 11.18 | 3.00× |
| 5 | 41.94 | 11.98 | 3.50× |
| 6 | 50.33 | 12.58 | 4.00× |

### Optional Follow-Up Experiments
- Vary chunk size (`64 KiB` vs. `256 KiB` vs. `1 MiB`) to measure protocol overhead vs. parallelism.
- Heterogeneous peer upload rates (e.g., `1 Mbit/s` slow peer vs. `8 Mbit/s` fast peer) to observe **tit-for-tat** choking decisions in logs.

---

## 8. Step-by-Step Build Roadmap

1. **Step 1 — Blueprint & Repo Skeleton:** Lock `DESIGN.md` and `WORK_DISTRIBUTION.md`, initialize `p2p/`, `scripts/`, `tests/`.
2. **Step 2 — Milestone 1 (Parallel):**
   - Track A: `protocol.py` + `algorithms.py` + unit tests.
   - Track B: `metainfo.py` + `storage.py` + `tracker.py` + unit tests.
3. **Step 3 — Milestone 2 (Parallel):**
   - Track A: `peer.py` + `cli.py` (`peer`, `theory`) + 6-peer loopback integration test.
   - Track B: `cs_server.py` + `cs_client.py` + VirtualBox `netns_setup.sh` / `netns_teardown.sh` + CS scaling verification.
4. **Step 4 — Milestone 3 (Integration):**
   - Combine in `run_benchmark.sh`, run $N = 1..6$ benchmarks in VirtualBox, verify SHA-1 digests and `tc` caps.
5. **Step 5 — Milestone 4 (Evaluation & Docs):**
   - Compare empirical vs. theoretical curves, inspect inter-peer sharing & tit-for-tat evidence, finalize `README.md` and report/presentation.
