"""End-to-end multi-peer P2P swarm integration tests on loopback (127.0.0.1)."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path

from p2p.cli import main as cli_main
from p2p.metainfo import create_metainfo
from p2p.peer import PeerNode
from p2p.tracker import TrackerServer


class TestP2PSwarmIntegration(unittest.TestCase):
    def test_six_peer_swarm_full_transfer_and_metrics(self) -> None:
        """6 leechers + 1 seeder + 1 tracker transfer a 2 MiB file with SHA-1 verification."""

        async def _scenario() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                src = tmp_path / "swarm_payload.bin"
                # 2 MiB + 777 bytes -> 33 chunks at 64 KiB
                payload = os.urandom(2 * 1024 * 1024 + 777)
                src.write_bytes(payload)

                with TrackerServer(host="127.0.0.1", port=0, interval=1, quiet=True) as tracker:
                    meta = create_metainfo(
                        src, tracker_url=tracker.url, chunk_size=65_536
                    )

                    seeder = PeerNode(
                        metainfo=meta,
                        file_path=src,
                        peer_id="seeder",
                        mode="seeder",
                        host="127.0.0.1",
                        port=0,
                        regular_slots=3,
                        rechoke_interval=0.5,
                        announce_interval=0.5,
                        rng_seed=100,
                    )
                    await seeder.start()

                    n_peers = 6
                    leechers: list[PeerNode] = []
                    for i in range(1, n_peers + 1):
                        node = PeerNode(
                            metainfo=meta,
                            file_path=tmp_path / f"peer_{i}.bin",
                            peer_id=f"peer-{i}",
                            mode="leecher",
                            host="127.0.0.1",
                            port=0,
                            seed_until_stopped=True,
                            metrics_out=tmp_path / f"metrics_{i}.json",
                            regular_slots=3,
                            pipeline_depth=2,
                            rechoke_interval=0.5,
                            announce_interval=0.5,
                            rng_seed=100 + i,
                        )
                        leechers.append(node)
                        await node.start()

                    try:
                        await asyncio.wait_for(
                            asyncio.gather(*(p.completed_event.wait() for p in leechers)),
                            timeout=30.0,
                        )

                        # Verify every peer produced exact bytes & valid Contract 5 metrics
                        for i, node in enumerate(leechers, start=1):
                            self.assertIsNotNone(node.metrics)
                            metrics = node.metrics
                            assert metrics is not None
                            self.assertEqual(metrics["peer_id"], f"peer-{i}")
                            self.assertEqual(metrics["file_size"], len(payload))
                            self.assertTrue(metrics["sha1_ok"])
                            self.assertEqual(metrics["bytes_downloaded"], len(payload))
                            self.assertEqual(metrics["corrupt_chunks"], 0)
                            self.assertEqual(
                                sum(metrics["chunks_by_peer"].values()), meta.num_chunks
                            )

                            saved_metrics = json.loads(
                                (tmp_path / f"metrics_{i}.json").read_text(encoding="utf-8")
                            )
                            self.assertEqual(saved_metrics, metrics)
                            self.assertEqual((tmp_path / f"peer_{i}.bin").read_bytes(), payload)

                        # Verify tracker sees all 7 completed peers (1 seeder + 6 leechers)
                        status = tracker.state.get_status()
                        self.assertEqual(status["swarms"][meta.info_hash]["complete"], n_peers + 1)
                    finally:
                        for node in leechers:
                            await node.stop()
                        await seeder.stop()

        asyncio.run(_scenario())

    def test_corrupt_chunk_rejected_and_retried_cleanly(self) -> None:
        """Seeder injects 1 corrupted chunk; leecher rejects it, re-requests, and succeeds."""

        async def _scenario() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                src = tmp_path / "corrupt_test.bin"
                payload = os.urandom(256 * 1024)  # 8 chunks of 32 KiB
                src.write_bytes(payload)

                with TrackerServer(host="127.0.0.1", port=0, interval=1, quiet=True) as tracker:
                    meta = create_metainfo(
                        src, tracker_url=tracker.url, chunk_size=32_768
                    )
                    seeder = PeerNode(
                        metainfo=meta,
                        file_path=src,
                        peer_id="seeder",
                        mode="seeder",
                        host="127.0.0.1",
                        port=0,
                        rechoke_interval=0.4,
                        announce_interval=0.4,
                        corrupt_once_chunk=3,
                        rng_seed=1,
                    )
                    leecher = PeerNode(
                        metainfo=meta,
                        file_path=tmp_path / "leecher.bin",
                        peer_id="peer-1",
                        mode="leecher",
                        host="127.0.0.1",
                        port=0,
                        seed_until_stopped=False,
                        rechoke_interval=0.4,
                        announce_interval=0.4,
                        rng_seed=2,
                    )
                    await seeder.start()
                    await leecher.start()
                    try:
                        await asyncio.wait_for(leecher.completed_event.wait(), timeout=15.0)
                        assert leecher.metrics is not None
                        self.assertTrue(leecher.metrics["sha1_ok"])
                        self.assertEqual(leecher.metrics["corrupt_chunks"], 1)
                        self.assertEqual((tmp_path / "leecher.bin").read_bytes(), payload)
                    finally:
                        await leecher.stop()
                        await seeder.stop()

        asyncio.run(_scenario())

    def test_theory_cli_subcommand(self) -> None:
        rc = cli_main(["theory", "--max-peers", "6"])
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
