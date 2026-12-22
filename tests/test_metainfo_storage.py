"""Unit tests for p2p.metainfo and p2p.storage (Contracts 1, 3, and 4)."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from p2p.metainfo import (
    Metainfo,
    compute_info_hash,
    create_metainfo,
    load_metainfo,
    save_metainfo,
    sha1_bytes,
    sha1_file,
)
from p2p.storage import (
    PieceStore,
    bitfield_to_set,
    pack_bitfield,
    unpack_bitfield,
)


class TestMetainfo(unittest.TestCase):
    def test_create_save_load_non_multiple_size(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "sample.bin"
            # 3 full chunks of 1024 B + 1 partial chunk of 300 B = 3372 B
            payload = os.urandom(3372)
            src.write_bytes(payload)

            meta = create_metainfo(src, tracker_url="http://10.0.0.10:6881", chunk_size=1024)
            self.assertEqual(meta.file_name, "sample.bin")
            self.assertEqual(meta.file_size, 3372)
            self.assertEqual(meta.chunk_size, 1024)
            self.assertEqual(meta.num_chunks, 4)
            self.assertEqual(meta.chunk_length(0), 1024)
            self.assertEqual(meta.chunk_length(3), 300)
            self.assertEqual(meta.file_sha1, sha1_bytes(payload))
            self.assertEqual(meta.file_sha1, sha1_file(src))

            meta_path = Path(tmp) / "sample.meta.json"
            save_metainfo(meta, meta_path)
            loaded = load_metainfo(meta_path)
            self.assertEqual(loaded, meta)

            # Verify canonical info_hash calculation matches Contract 1
            expected_ih = compute_info_hash(
                meta.file_name, meta.file_size, meta.chunk_size, meta.chunk_hashes
            )
            self.assertEqual(loaded.info_hash, expected_ih)

    def test_empty_file_metainfo(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "empty.bin"
            src.write_bytes(b"")
            meta = create_metainfo(src, tracker_url="http://127.0.0.1:6881", chunk_size=256)
            self.assertEqual(meta.file_size, 0)
            self.assertEqual(meta.num_chunks, 0)
            self.assertEqual(meta.chunk_hashes, [])

    def test_tampered_info_hash_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "data.bin"
            src.write_bytes(b"hello world" * 100)
            meta = create_metainfo(src, tracker_url="http://127.0.0.1:6881", chunk_size=256)
            meta_path = Path(tmp) / "bad.meta.json"
            raw = meta.to_dict()
            raw["info_hash"] = "0" * 40
            meta_path.write_text(json.dumps(raw), encoding="utf-8")

            with self.assertRaises(ValueError):
                load_metainfo(meta_path, verify_info_hash=True)

            # Still loads if verification explicitly disabled
            loaded = load_metainfo(meta_path, verify_info_hash=False)
            self.assertEqual(loaded.info_hash, "0" * 40)

    def test_invalid_chunk_count_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Metainfo(
                file_name="x.bin",
                file_size=2048,
                chunk_size=1024,
                chunk_hashes=["a" * 40],  # should be 2
                file_sha1="b" * 40,
                info_hash="c" * 40,
                tracker_url="http://127.0.0.1:6881",
            )


class TestBitfield(unittest.TestCase):
    def test_msb_first_pack_and_unpack(self) -> None:
        # 10 chunks -> 2 bytes: chunk 0 (0x80), chunk 7 (0x01), chunk 8 (0x80 in byte 1)
        packed = pack_bitfield({0, 7, 8}, num_chunks=10)
        self.assertEqual(packed, bytes([0b10000001, 0b10000000]))

        bits = unpack_bitfield(packed, num_chunks=10)
        self.assertEqual(bits, [True, False, False, False, False, False, False, True, True, False])
        self.assertEqual(bitfield_to_set(packed, num_chunks=10), {0, 7, 8})
        self.assertEqual(pack_bitfield(bits, num_chunks=10), packed)

    def test_nonzero_spare_bits_rejected(self) -> None:
        # 10 chunks -> 6 spare trailing bits in byte 1; setting bit 0 violates BEP 3
        with self.assertRaises(ValueError):
            unpack_bitfield(bytes([0x00, 0x01]), num_chunks=10)

    def test_wrong_length_rejected(self) -> None:
        with self.assertRaises(ValueError):
            unpack_bitfield(bytes([0xFF]), num_chunks=10)


class TestPieceStore(unittest.TestCase):
    def test_seeder_read_and_leecher_out_of_order_assembly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "payload.bin"
            dst = Path(tmp) / "downloaded.bin"
            payload = os.urandom(4500)  # 5 chunks at 1024 B (last chunk = 404 B)
            src.write_bytes(payload)
            meta = create_metainfo(src, tracker_url="http://127.0.0.1:6881", chunk_size=1024)

            with PieceStore(meta, src, is_seeder=True) as seeder, PieceStore(
                meta, dst, is_seeder=False
            ) as leecher:
                self.assertTrue(seeder.is_complete())
                self.assertTrue(seeder.verify_full_file())
                self.assertEqual(seeder.bitfield_bytes(), bytes([0b11111000]))

                self.assertFalse(leecher.is_complete())
                self.assertEqual(leecher.bitfield_bytes(), bytes([0b00000000]))
                self.assertEqual(leecher.bytes_left, len(payload))

                # Reading unowned chunk fails with KeyError
                with self.assertRaises(KeyError):
                    leecher.read_chunk(0)

                # Write chunks out of order
                for idx in (4, 1, 3, 0, 2):
                    chunk = seeder.read_chunk(idx)
                    self.assertTrue(leecher.write_chunk(idx, chunk))
                    self.assertTrue(leecher.has_chunk(idx))

                self.assertTrue(leecher.is_complete())
                self.assertTrue(leecher.verify_full_file())
                self.assertEqual(leecher.bitfield_bytes(), seeder.bitfield_bytes())
                self.assertEqual(leecher.bytes_left, 0)

            self.assertEqual(dst.read_bytes(), payload)

    def test_corrupt_chunk_rejected_without_marking_have(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "payload.bin"
            dst = Path(tmp) / "leecher.bin"
            payload = os.urandom(2500)
            src.write_bytes(payload)
            meta = create_metainfo(src, tracker_url="http://127.0.0.1:6881", chunk_size=1024)

            with PieceStore(meta, src, is_seeder=True) as seeder, PieceStore(
                meta, dst, is_seeder=False
            ) as leecher:
                good_chunk = seeder.read_chunk(1)
                flipped = bytearray(good_chunk)
                flipped[0] ^= 0xFF

                # SHA-1 mismatch
                self.assertFalse(leecher.write_chunk(1, bytes(flipped)))
                self.assertFalse(leecher.has_chunk(1))

                # Wrong length
                self.assertFalse(leecher.write_chunk(1, good_chunk[:-1]))
                self.assertFalse(leecher.has_chunk(1))

                # Valid retry succeeds
                self.assertTrue(leecher.write_chunk(1, good_chunk))
                self.assertTrue(leecher.has_chunk(1))

    def test_leecher_resume_existing_partial_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "payload.bin"
            dst = Path(tmp) / "partial.bin"
            payload = os.urandom(3072)
            src.write_bytes(payload)
            meta = create_metainfo(src, tracker_url="http://127.0.0.1:6881", chunk_size=1024)

            with PieceStore(meta, src, is_seeder=True) as seeder:
                with PieceStore(meta, dst, is_seeder=False) as first:
                    self.assertTrue(first.write_chunk(0, seeder.read_chunk(0)))
                    self.assertTrue(first.write_chunk(2, seeder.read_chunk(2)))

                # Re-open same partial file and confirm chunks 0 and 2 are detected
                with PieceStore(meta, dst, is_seeder=False) as resumed:
                    self.assertEqual(resumed.have_set(), {0, 2})
                    self.assertFalse(resumed.is_complete())
                    self.assertTrue(resumed.write_chunk(1, seeder.read_chunk(1)))
                    self.assertTrue(resumed.is_complete())
                    self.assertTrue(resumed.verify_full_file())

    def test_corrupt_seeder_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "payload.bin"
            src.write_bytes(b"A" * 2048)
            meta = create_metainfo(src, tracker_url="http://127.0.0.1:6881", chunk_size=1024)
            # Corrupt source file on disk
            src.write_bytes(b"B" * 2048)
            with self.assertRaises(ValueError):
                PieceStore(meta, src, is_seeder=True)


if __name__ == "__main__":
    unittest.main()
