"""End-to-end tests for Client-Server baseline and Member B CLI commands."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path

from p2p.cli import main as cli_main
from p2p.cs_client import download_from_cs_server
from p2p.cs_server import CSServer
from p2p.metainfo import create_metainfo, save_metainfo


class TestClientServerBaseline(unittest.TestCase):
    def test_concurrent_multi_client_download_and_metrics(self) -> None:
        async def _scenario() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                src = tmp_path / "payload.bin"
                payload = os.urandom(1_048_576 + 12345)  # ~1 MiB non-multiple
                src.write_bytes(payload)

                meta = create_metainfo(
                    src, tracker_url="http://127.0.0.1:6881", chunk_size=262_144
                )
                server = CSServer(
                    file_path=src, host="127.0.0.1", port=0, metainfo=meta
                )
                await server.start()
                host, port = server.address

                try:
                    n_clients = 4
                    tasks = [
                        download_from_cs_server(
                            host=host,
                            port=port,
                            output_path=tmp_path / f"out_{i}.bin",
                            peer_id=f"peer-{i}",
                            metainfo=meta,
                            metrics_out=tmp_path / f"metrics_{i}.json",
                        )
                        for i in range(1, n_clients + 1)
                    ]
                    results = await asyncio.gather(*tasks)

                    self.assertEqual(server.completed_transfers, n_clients)
                    self.assertEqual(server.total_bytes_sent, n_clients * len(payload))

                    for i, metrics in enumerate(results, start=1):
                        self.assertEqual(metrics["peer_id"], f"peer-{i}")
                        self.assertEqual(metrics["file_size"], len(payload))
                        self.assertTrue(metrics["sha1_ok"])
                        self.assertEqual(metrics["bytes_downloaded"], len(payload))
                        self.assertEqual(metrics["bytes_uploaded"], 0)
                        self.assertEqual(metrics["corrupt_chunks"], 0)
                        self.assertEqual(metrics["chunks_by_peer"], {"cs-server": meta.num_chunks})
                        self.assertGreaterEqual(metrics["end_ts"], metrics["start_ts"])

                        # Verify file on disk and atomic metrics JSON
                        out_file = tmp_path / f"out_{i}.bin"
                        self.assertEqual(out_file.read_bytes(), payload)

                        saved_metrics = json.loads(
                            (tmp_path / f"metrics_{i}.json").read_text(encoding="utf-8")
                        )
                        self.assertEqual(saved_metrics, metrics)
                finally:
                    await server.close()

        asyncio.run(_scenario())

    def test_metainfo_mismatch_rejected(self) -> None:
        async def _scenario() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                src = tmp_path / "a.bin"
                other = tmp_path / "b.bin"
                src.write_bytes(b"X" * 4096)
                other.write_bytes(b"Y" * 4096)

                wrong_meta = create_metainfo(other, tracker_url="http://127.0.0.1:6881", chunk_size=1024)
                server = CSServer(file_path=src, host="127.0.0.1", port=0)
                await server.start()
                host, port = server.address
                try:
                    with self.assertRaises(ValueError):
                        await download_from_cs_server(
                            host=host,
                            port=port,
                            output_path=tmp_path / "out.bin",
                            peer_id="peer-bad",
                            metainfo=wrong_meta,
                        )
                finally:
                    await server.close()

        asyncio.run(_scenario())


class TestCLISmoke(unittest.TestCase):
    def test_make_meta_and_verify_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            src = tmp_path / "cli_test.bin"
            meta_file = tmp_path / "cli_test.meta.json"
            src.write_bytes(os.urandom(5000))

            rc = cli_main(
                [
                    "make-meta",
                    "--file",
                    str(src),
                    "--output",
                    str(meta_file),
                    "--tracker-url",
                    "http://10.0.0.10:6881",
                    "--chunk-size",
                    "1024",
                ]
            )
            self.assertEqual(rc, 0)
            self.assertTrue(meta_file.is_file())

            rc_ok = cli_main(["verify", "--file", str(src), "--meta", str(meta_file)])
            self.assertEqual(rc_ok, 0)

            # Corrupt 1 byte -> verify returns non-zero
            bad = tmp_path / "corrupt.bin"
            data = bytearray(src.read_bytes())
            data[0] ^= 0x01
            bad.write_bytes(bytes(data))
            rc_bad = cli_main(["verify", "--file", str(bad), "--meta", str(meta_file)])
            self.assertEqual(rc_bad, 2)


if __name__ == "__main__":
    unittest.main()
