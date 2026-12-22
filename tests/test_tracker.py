"""Unit and HTTP integration tests for p2p.tracker (Contract 2)."""

from __future__ import annotations

import json
import unittest
import urllib.error
import urllib.request

from p2p.tracker import TrackerServer, TrackerState, announce_to_tracker


class _FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TestTrackerState(unittest.TestCase):
    def test_announce_lifecycle_and_counts(self) -> None:
        clock = _FakeClock()
        state = TrackerState(interval=3, peer_timeout=10.0, clock=clock)
        ih = "a" * 40

        # Seeder joins (completed via left=0)
        resp_seed = state.handle_announce(
            {
                "info_hash": ih,
                "peer_id": "seeder",
                "ip": "10.0.0.11",
                "port": 6890,
                "event": "started",
                "downloaded": 1000,
                "uploaded": 0,
                "left": 0,
            },
            remote_ip="10.0.0.11",
        )
        self.assertEqual(resp_seed["interval"], 3)
        self.assertEqual(resp_seed["complete"], 1)
        self.assertEqual(resp_seed["incomplete"], 0)
        self.assertEqual(resp_seed["peers"], [])

        # Peer 1 joins with empty IP -> falls back to remote_ip
        resp_p1 = state.handle_announce(
            {
                "info_hash": ih,
                "peer_id": "peer-1",
                "ip": "",
                "port": 6901,
                "event": "started",
                "downloaded": 0,
                "uploaded": 0,
                "left": 1000,
            },
            remote_ip="10.0.0.101",
        )
        self.assertEqual(resp_p1["complete"], 1)
        self.assertEqual(resp_p1["incomplete"], 1)
        self.assertEqual(
            resp_p1["peers"],
            [{"peer_id": "seeder", "ip": "10.0.0.11", "port": 6890, "completed": True}],
        )

        # Peer 2 joins with 0.0.0.0 -> falls back to remote_ip
        resp_p2 = state.handle_announce(
            {
                "info_hash": ih,
                "peer_id": "peer-2",
                "ip": "0.0.0.0",
                "port": 6902,
                "event": "started",
                "downloaded": 0,
                "uploaded": 0,
                "left": 1000,
            },
            remote_ip="10.0.0.102",
        )
        self.assertEqual(resp_p2["complete"], 1)
        self.assertEqual(resp_p2["incomplete"], 2)
        peer_ids = [p["peer_id"] for p in resp_p2["peers"]]
        self.assertEqual(peer_ids, ["peer-1", "seeder"])
        self.assertEqual(resp_p2["peers"][0]["ip"], "10.0.0.101")

        # Peer 1 completes
        resp_done = state.handle_announce(
            {
                "info_hash": ih,
                "peer_id": "peer-1",
                "ip": "10.0.0.101",
                "port": 6901,
                "event": "completed",
                "downloaded": 1000,
                "uploaded": 500,
                "left": 0,
            },
            remote_ip="10.0.0.101",
        )
        self.assertEqual(resp_done["complete"], 2)
        self.assertEqual(resp_done["incomplete"], 1)

        # Peer 2 stops
        resp_stop = state.handle_announce(
            {
                "info_hash": ih,
                "peer_id": "peer-2",
                "ip": "10.0.0.102",
                "port": 6902,
                "event": "stopped",
                "downloaded": 200,
                "uploaded": 0,
                "left": 800,
            },
            remote_ip="10.0.0.102",
        )
        self.assertEqual(resp_stop["complete"], 2)
        self.assertEqual(resp_stop["incomplete"], 0)

    def test_stale_peer_pruning(self) -> None:
        clock = _FakeClock()
        state = TrackerState(interval=3, peer_timeout=10.0, clock=clock)
        ih = "b" * 40

        state.handle_announce(
            {"info_hash": ih, "peer_id": "peer-old", "ip": "10.0.0.101", "port": 6901, "left": 100},
            remote_ip="10.0.0.101",
        )
        clock.advance(11.0)

        status = state.get_status()
        self.assertEqual(status["total_swarms"], 0)
        self.assertEqual(state.get_peers(ih)["peers"], [])

    def test_invalid_announce_payloads(self) -> None:
        state = TrackerState()
        with self.assertRaises(ValueError):
            state.handle_announce({"info_hash": "", "peer_id": "p1", "port": 6901}, "127.0.0.1")
        with self.assertRaises(ValueError):
            state.handle_announce({"info_hash": "a" * 40, "peer_id": "p1", "port": 0}, "127.0.0.1")
        with self.assertRaises(ValueError):
            state.handle_announce(
                {"info_hash": "a" * 40, "peer_id": "p1", "port": 6901, "event": "unknown"},
                "127.0.0.1",
            )


class TestTrackerHTTPServer(unittest.TestCase):
    def test_http_endpoints(self) -> None:
        ih = "c" * 40
        with TrackerServer(host="127.0.0.1", port=0, interval=3, quiet=True) as srv:
            base = srv.url

            # Seeder announces
            r1 = announce_to_tracker(
                base,
                {
                    "info_hash": ih,
                    "peer_id": "seeder",
                    "ip": "127.0.0.1",
                    "port": 6890,
                    "event": "started",
                    "downloaded": 1024,
                    "uploaded": 0,
                    "left": 0,
                },
            )
            self.assertEqual(r1["complete"], 1)
            self.assertEqual(r1["peers"], [])

            # Leecher announces
            r2 = announce_to_tracker(
                base,
                {
                    "info_hash": ih,
                    "peer_id": "peer-1",
                    "ip": "",
                    "port": 6901,
                    "event": "started",
                    "downloaded": 0,
                    "uploaded": 0,
                    "left": 1024,
                },
            )
            self.assertEqual(r2["complete"], 1)
            self.assertEqual(r2["incomplete"], 1)
            self.assertEqual(len(r2["peers"]), 1)
            self.assertEqual(r2["peers"][0]["peer_id"], "seeder")

            # GET /status
            with urllib.request.urlopen(f"{base}/status", timeout=5.0) as resp:
                self.assertEqual(resp.status, 200)
                status = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(status["total_swarms"], 1)
            self.assertEqual(status["swarms"][ih]["total_peers"], 2)
            self.assertEqual(status["swarms"][ih]["complete"], 1)
            self.assertEqual(status["swarms"][ih]["incomplete"], 1)

            # GET /peers?info_hash=<ih>
            with urllib.request.urlopen(f"{base}/peers?info_hash={ih}", timeout=5.0) as resp:
                self.assertEqual(resp.status, 200)
                peers_body = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(peers_body["info_hash"], ih)
            self.assertEqual(len(peers_body["peers"]), 2)

            # Invalid JSON returns HTTP 400
            bad_req = urllib.request.Request(
                f"{base}/announce",
                data=b"{not-json",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(bad_req, timeout=5.0)
            try:
                self.assertEqual(ctx.exception.code, 400)
            finally:
                ctx.exception.close()

            # Unknown path returns HTTP 404
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(f"{base}/does-not-exist", timeout=5.0)
            try:
                self.assertEqual(ctx.exception.code, 404)
            finally:
                ctx.exception.close()


if __name__ == "__main__":
    unittest.main()
