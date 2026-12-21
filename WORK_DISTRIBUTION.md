# P2PTorrent — Team Work Distribution (2 Members)

This document splits the project into two balanced tracks so both members get substantive networking/implementation work, can develop in parallel with minimal merge conflicts, and converge cleanly at each milestone.

---

## Phase 0: Do Together First (Shared Contract Checklist)

Before branching off, both members confirm the 5 shared contracts in [DESIGN.md](DESIGN.md):
- [ ] **Metainfo (`.meta.json`)** fields (`file_name`, `file_size`, `chunk_size`, `chunk_hashes`, `file_sha1`, `info_hash`, `tracker_url`)
- [ ] **Tracker HTTP API** (`POST /announce` request/response JSON, `GET /status`, `GET /peers`)
- [ ] **Peer Wire Protocol** framing (`[4B length][1B type][payload]`) and message IDs (`0`–`10`)
- [ ] **Python Module Boundaries** (`PieceStore` methods in `storage.py` and pure functions in `algorithms.py`)
- [ ] **Common Metrics JSON** schema written by both P2P peers and Client-Server clients

---

## Balanced Task Split (Member A vs. Member B)

| Area | **Member A — P2P Core & Protocol** | **Member B — Data, Tracker, Baseline & Linux Testbed** |
|---|---|---|
| **Core Modules** | • `p2p/protocol.py` — length-prefixed TCP framing & message codecs (`HANDSHAKE`, `BITFIELD`, `HAVE`, `INTERESTED`, `CHOKE`/`UNCHOKE`, `REQUEST`, `PIECE`)<br>• `p2p/algorithms.py` — **Rarest-First**, **Tit-for-Tat**, **Optimistic Unchoking**<br>• `p2p/peer.py` — `asyncio` multi-peer downloader/uploader state machine & pipelining | • `p2p/metainfo.py` — file splitting into chunks & SHA-1 hashing (`.meta.json`)<br>• `p2p/storage.py` — `PieceStore` (random-access chunk I/O, SHA-1 verification, bitfield pack/unpack)<br>• `p2p/tracker.py` — HTTP JSON tracker (`/announce`, `/status`, `/peers`, stale-peer cleanup)<br>• `p2p/cs_server.py` & `p2p/cs_client.py` — concurrent Client-Server baseline |
| **Linux VM / Testbed** | • Local loopback tests (4–6 peers on `127.0.0.1`)<br>• Debug peer behavior (multi-peer downloads, corrupt chunk rejection, choking logs) | • Set up VirtualBox Linux VM (`iproute2`, `ethtool`, Python 3)<br>• Write `scripts/netns_setup.sh` & `scripts/netns_teardown.sh` (`ip netns`, `veth`, bridge, `tc` caps)<br>• Write `scripts/run_benchmark.sh` (automated P2P vs. Client-Server runs for $N = 1..6$) |
| **Testing** | • Unit tests for `protocol.py` & `algorithms.py`<br>• End-to-end multi-peer P2P swarm integration test | • Unit tests for `metainfo.py`, `storage.py`, `tracker.py`<br>• End-to-end Client-Server test & verify `tc` link caps actually limit throughput |
| **Report & Demo** | • Explain BitTorrent architecture, wire protocol, rarest-first, tit-for-tat<br>• Analyze P2P logs (inter-peer chunk sharing %, choking transitions) | • Explain Client-Server vs. P2P theory (Kurose & Ross §2.5), `ip netns` topology, and `tc` qdiscs<br>• Plot empirical P2P vs. Client-Server distribution times against theoretical curves |

*(Both members share `p2p/cli.py` and `README.md` by adding the subcommands/sections for their own modules.)*

---

## Parallel Milestones & Sync Points

### Milestone 1 — Foundations (No Cross-Dependency)
- **Member A:** Implement and unit-test `p2p/protocol.py` and `p2p/algorithms.py` (rarest-first, tit-for-tat, Kurose & Ross bounds).
- **Member B:** Implement and unit-test `p2p/metainfo.py`, `p2p/storage.py`, and `p2p/tracker.py`.
- **Sync Point 1:** Merge both branches to `main`. Member A now has real `PieceStore` and `TrackerServer` modules to integrate with.

### Milestone 2 — Working Applications & Testbed
- **Member A:** Implement `p2p/peer.py` (using `PieceStore`, `Tracker`, `protocol`, `algorithms`), wire up `peer`/`theory` CLI commands, and pass a 4–6 peer loopback integration test.
- **Member B:** Implement `p2p/cs_server.py` + `p2p/cs_client.py`, set up the VirtualBox Linux VM, build `scripts/netns_setup.sh` + `scripts/netns_teardown.sh` with `tc`, and run the Client-Server scaling experiment ($N = 1..6$) first.
- **Sync Point 2:** Merge to `main`. Both P2P and Client-Server work independently, and the VirtualBox `netns` + `tc` environment is verified.

### Milestone 3 — Integration & Scaling Benchmarks
- **Member A + Member B (Together):** Plug `peer.py` into `scripts/run_benchmark.sh` inside the VirtualBox namespaces, run P2P vs. Client-Server for $N = 1..6$, verify every peer's SHA-1 digest passes, and compare empirical timings against Kurose & Ross §2.5 bounds.

### Milestone 4 — Analysis, Plots & Presentation
- **Member A:** P2P behavior analysis (rarest-first / tit-for-tat / peer-sharing evidence) and protocol report/slides.
- **Member B:** Distribution-time plots, namespace/`tc` topology diagram, and benchmark report/slides.

---

## Collaboration Guidelines

1. **Git Branching:** Use separate branches (e.g., `feat/p2p-core` for Member A and `feat/tracker-testbed` for Member B) and merge at each milestone sync point—file ownership barely overlaps.
2. **Validate `tc` Early:** In Milestone 2, test `cs_server`/`cs_client` on a `10 MiB` file with a `10mbit` cap for $N = 1$. It should take roughly `8.4–9.0 s`, confirming `ip netns` and `tc` are shaping accurately before layering P2P on top.
3. **Cross-Review Before Demo:** Once Milestone 3 is done, each member reads through the other's modules so both can confidently explain any part of BitTorrent, Python `asyncio`, `ip netns`, or `tc`.
