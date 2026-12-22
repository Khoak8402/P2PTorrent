"""Unit tests for p2p.protocol (Contract 3) and p2p.algorithms (Contract 4)."""

from __future__ import annotations

import asyncio
import random
import unittest

from p2p.algorithms import (
    PeerRateInfo,
    compute_unchoke_set,
    kurose_ross_bounds,
    select_rarest_chunk,
)
from p2p.protocol import (
    PROTOCOL_NAME,
    MessageType,
    ProtocolError,
    decode_handshake,
    decode_index,
    decode_piece,
    encode_frame,
    encode_handshake,
    encode_index,
    encode_piece,
    read_frame,
)


class TestProtocol(unittest.TestCase):
    def test_frame_roundtrip_and_fragmented_tcp_reads(self) -> None:
        async def _scenario() -> None:
            frames = [
                (MessageType.KEEPALIVE, b""),
                (MessageType.CHOKE, b""),
                (MessageType.UNCHOKE, b""),
                (MessageType.INTERESTED, b""),
                (MessageType.NOT_INTERESTED, b""),
                (MessageType.HAVE, encode_index(7)),
                (MessageType.BITFIELD, bytes([0b10101000])),
                (MessageType.REQUEST, encode_index(12)),
                (MessageType.PIECE, encode_piece(12, b"hello-chunk-bytes")),
                (MessageType.CANCEL, encode_index(12)),
                (
                    MessageType.HANDSHAKE,
                    encode_handshake("a" * 40, "peer-1", 6901),
                ),
            ]
            wire = b"".join(encode_frame(t, p) for t, p in frames)

            # Simulate fragmented TCP stream delivering 3 bytes at a time
            reader = asyncio.StreamReader()
            for i in range(0, len(wire), 3):
                reader.feed_data(wire[i : i + 3])
            reader.feed_eof()

            decoded = []
            while True:
                item = await read_frame(reader)
                if item is None:
                    break
                decoded.append(item)

            self.assertEqual(decoded, frames)

        asyncio.run(_scenario())

    def test_handshake_and_payload_codecs(self) -> None:
        hs_raw = encode_handshake("f" * 40, "seeder", 6890)
        hs = decode_handshake(hs_raw)
        self.assertEqual(hs["protocol"], PROTOCOL_NAME)
        self.assertEqual(hs["info_hash"], "f" * 40)
        self.assertEqual(hs["peer_id"], "seeder")
        self.assertEqual(hs["listen_port"], 6890)

        self.assertEqual(decode_index(encode_index(42)), 42)
        idx, body = decode_piece(encode_piece(5, b"xyz"))
        self.assertEqual((idx, body), (5, b"xyz"))

        with self.assertRaises(ProtocolError):
            decode_index(b"\x00\x01")
        with self.assertRaises(ProtocolError):
            decode_piece(b"\x00\x01")
        with self.assertRaises(ProtocolError):
            decode_handshake(b"{bad-json")

    def test_invalid_frame_raises_protocol_error(self) -> None:
        async def _scenario() -> None:
            # Unknown message type ID = 99
            reader = asyncio.StreamReader()
            reader.feed_data(b"\x00\x00\x00\x01\x63")
            reader.feed_eof()
            with self.assertRaises(ProtocolError):
                await read_frame(reader)

            # Truncated frame body
            reader2 = asyncio.StreamReader()
            reader2.feed_data(b"\x00\x00\x00\x05\x05\x00")
            reader2.feed_eof()
            with self.assertRaises(ProtocolError):
                await read_frame(reader2)

        asyncio.run(_scenario())


class TestRarestFirst(unittest.TestCase):
    def test_picks_strictly_rarest_chunk(self) -> None:
        # Chunk 0: rarity 3, Chunk 1: rarity 2, Chunk 2: rarity 1 (rarest!)
        all_peers = [
            {0, 1, 2},
            {0, 1},
            {0},
        ]
        chosen = select_rarest_chunk(
            have=set(),
            remote_bitfield={0, 1, 2},
            all_peer_bitfields=all_peers,
            in_flight=set(),
            rng=random.Random(1),
        )
        self.assertEqual(chosen, 2)

    def test_skips_in_flight_unless_endgame(self) -> None:
        all_peers = [{0, 1}]
        chosen = select_rarest_chunk(
            have={0},
            remote_bitfield={0, 1},
            all_peer_bitfields=all_peers,
            in_flight={1},
            rng=random.Random(1),
            allow_endgame=False,
        )
        self.assertIsNone(chosen)

        endgame = select_rarest_chunk(
            have={0},
            remote_bitfield={0, 1},
            all_peer_bitfields=all_peers,
            in_flight={1},
            rng=random.Random(1),
            allow_endgame=True,
        )
        self.assertEqual(endgame, 1)

    def test_random_tie_breaking_diversifies_initial_picks(self) -> None:
        # Only seeder has all 20 chunks -> every chunk has rarity 1
        seeder_bf = set(range(20))
        picks = {
            select_rarest_chunk(
                have=set(),
                remote_bitfield=seeder_bf,
                all_peer_bitfields=[seeder_bf],
                in_flight=set(),
                rng=random.Random(seed),
            )
            for seed in range(10)
        }
        self.assertGreater(len(picks), 1)

    def test_supports_bool_list_bitfields(self) -> None:
        chosen = select_rarest_chunk(
            have=[True, False, False],
            remote_bitfield=[True, True, True],
            all_peer_bitfields=[[True, True, True], [True, True, False]],
            in_flight=set(),
            rng=random.Random(0),
        )
        self.assertEqual(chosen, 2)


class TestTitForTat(unittest.TestCase):
    def test_leecher_ranks_by_download_rate_plus_optimistic(self) -> None:
        peers = [
            PeerRateInfo("p1", interested=True, download_rate=500.0, upload_rate=10.0),
            PeerRateInfo("p2", interested=True, download_rate=400.0, upload_rate=10.0),
            PeerRateInfo("p3", interested=True, download_rate=300.0, upload_rate=10.0),
            PeerRateInfo("p4", interested=True, download_rate=50.0, upload_rate=10.0),
            PeerRateInfo("p5", interested=True, download_rate=10.0, upload_rate=10.0),
            PeerRateInfo("p6", interested=False, download_rate=9999.0, upload_rate=10.0),
        ]
        unchoked, opt = compute_unchoke_set(
            peers=peers,
            is_seeder=False,
            regular_slots=3,
            current_optimistic=None,
            rotate_optimistic=False,
            rng=random.Random(42),
        )
        self.assertTrue({"p1", "p2", "p3"}.issubset(unchoked))
        self.assertEqual(len(unchoked), 4)
        self.assertIn(opt, {"p4", "p5"})
        self.assertNotIn("p6", unchoked)

        # Without rotation, keep existing optimistic peer
        unchoked2, opt2 = compute_unchoke_set(
            peers=peers,
            is_seeder=False,
            regular_slots=3,
            current_optimistic=opt,
            rotate_optimistic=False,
            rng=random.Random(99),
        )
        self.assertEqual(opt2, opt)
        self.assertEqual(unchoked2, {"p1", "p2", "p3", opt})

        # With rotation, switch to the other choked interested peer
        unchoked3, opt3 = compute_unchoke_set(
            peers=peers,
            is_seeder=False,
            regular_slots=3,
            current_optimistic=opt,
            rotate_optimistic=True,
            rng=random.Random(99),
        )
        self.assertNotEqual(opt3, opt)
        self.assertIn(opt3, {"p4", "p5"})
        self.assertEqual(len(unchoked3), 4)

    def test_seeder_ranks_by_upload_rate(self) -> None:
        peers = [
            PeerRateInfo("p1", interested=True, download_rate=0.0, upload_rate=100.0),
            PeerRateInfo("p2", interested=True, download_rate=0.0, upload_rate=900.0),
            PeerRateInfo("p3", interested=True, download_rate=0.0, upload_rate=500.0),
            PeerRateInfo("p4", interested=True, download_rate=0.0, upload_rate=50.0),
        ]
        unchoked, opt = compute_unchoke_set(
            peers=peers,
            is_seeder=True,
            regular_slots=2,
            rng=random.Random(7),
        )
        self.assertTrue({"p2", "p3"}.issubset(unchoked))
        self.assertEqual(len(unchoked), 3)
        self.assertIn(opt, {"p1", "p4"})


class TestKuroseRossBounds(unittest.TestCase):
    def test_matches_design_doc_table(self) -> None:
        # DESIGN.md §7: F=10 MiB, u_s=10 Mbps, u_i=5 Mbps, d_i=20 Mbps
        file_size = 10 * 1024 * 1024
        expected = {
            1: (8.39, 8.39),
            2: (16.78, 8.39),
            3: (25.17, 10.07),
            4: (33.55, 11.18),
            5: (41.94, 11.98),
            6: (50.33, 12.58),
        }
        for n, (exp_cs, exp_p2p) in expected.items():
            d_cs, d_p2p = kurose_ross_bounds(
                file_size_bytes=file_size,
                num_peers=n,
                server_up_bps=10e6,
                peer_up_bps=5e6,
                peer_down_bps=20e6,
            )
            self.assertAlmostEqual(d_cs, exp_cs, places=2)
            self.assertAlmostEqual(d_p2p, exp_p2p, places=2)

    def test_heterogeneous_peer_rates(self) -> None:
        d_cs, d_p2p = kurose_ross_bounds(
            file_size_bytes=1_000_000,
            num_peers=2,
            server_up_bps=10e6,
            peer_up_bps=[1e6, 9e6],
            peer_down_bps=[20e6, 2e6],
        )
        # F = 8 Mbit, d_min = 2 Mbit/s -> F/d_min = 4.0s dominates both
        self.assertAlmostEqual(d_cs, 4.0, places=4)
        self.assertAlmostEqual(d_p2p, 4.0, places=4)


if __name__ == "__main__":
    unittest.main()
