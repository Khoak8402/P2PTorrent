"""Stdlib HTTP JSON tracker for P2PTorrent (Contract 2).

Endpoints:
  - POST /announce
  - GET  /status
  - GET  /peers?info_hash=<hex>
"""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable

logger = logging.getLogger(__name__)

VALID_EVENTS = {"started", "completed", "stopped", ""}
DEFAULT_ANNOUNCE_INTERVAL = 3
DEFAULT_PEER_TIMEOUT = 30.0
MAX_REQUEST_BODY_BYTES = 65_536


@dataclass
class PeerRecord:
    """In-memory peer state tracked per swarm."""

    peer_id: str
    ip: str
    port: int
    completed: bool
    downloaded: int
    uploaded: int
    left: int
    last_seen: float

    def to_announce_dict(self) -> dict[str, Any]:
        return {
            "peer_id": self.peer_id,
            "ip": self.ip,
            "port": self.port,
            "completed": self.completed,
        }

    def to_debug_dict(self, now: float) -> dict[str, Any]:
        return {
            "peer_id": self.peer_id,
            "ip": self.ip,
            "port": self.port,
            "completed": self.completed,
            "downloaded": self.downloaded,
            "uploaded": self.uploaded,
            "left": self.left,
            "last_seen_ago_sec": round(max(0.0, now - self.last_seen), 3),
        }


class TrackerState:
    """Thread-safe in-memory swarm registry with stale-peer cleanup."""

    def __init__(
        self,
        interval: int = DEFAULT_ANNOUNCE_INTERVAL,
        peer_timeout: float = DEFAULT_PEER_TIMEOUT,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if interval <= 0:
            raise ValueError("interval must be positive")
        if peer_timeout <= 0:
            raise ValueError("peer_timeout must be positive")
        self.interval = interval
        self.peer_timeout = peer_timeout
        self._clock = clock
        self._lock = threading.Lock()
        self._swarms: dict[str, dict[str, PeerRecord]] = {}

    def _prune_locked(self, now: float) -> int:
        removed = 0
        empty_swarms: list[str] = []
        for info_hash, peers in self._swarms.items():
            stale_ids = [
                pid
                for pid, rec in peers.items()
                if (now - rec.last_seen) > self.peer_timeout
            ]
            for pid in stale_ids:
                del peers[pid]
                removed += 1
            if not peers:
                empty_swarms.append(info_hash)
        for ih in empty_swarms:
            del self._swarms[ih]
        return removed

    def prune_stale(self) -> int:
        """Remove peers that have exceeded ``peer_timeout``."""
        with self._lock:
            return self._prune_locked(self._clock())

    def handle_announce(
        self,
        payload: dict[str, Any],
        remote_ip: str,
    ) -> dict[str, Any]:
        """Process a ``POST /announce`` JSON payload and return Contract 2 response."""
        if not isinstance(payload, dict):
            raise ValueError("Announce payload must be a JSON object")

        info_hash = payload.get("info_hash")
        peer_id = payload.get("peer_id")
        port = payload.get("port")
        raw_ip = payload.get("ip", "")
        event = payload.get("event", "")
        downloaded = payload.get("downloaded", 0)
        uploaded = payload.get("uploaded", 0)
        left = payload.get("left", 0)

        if not isinstance(info_hash, str) or not info_hash.strip():
            raise ValueError("info_hash must be a non-empty string")
        if not isinstance(peer_id, str) or not peer_id.strip():
            raise ValueError("peer_id must be a non-empty string")
        if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
            raise ValueError("port must be an integer in [1, 65535]")
        if not isinstance(event, str) or event not in VALID_EVENTS:
            raise ValueError(f"event must be one of {sorted(VALID_EVENTS)}")
        for field_name, val in (
            ("downloaded", downloaded),
            ("uploaded", uploaded),
            ("left", left),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValueError(f"{field_name} must be a non-negative integer")

        ip = raw_ip.strip() if isinstance(raw_ip, str) else ""
        if not ip or ip == "0.0.0.0":
            ip = remote_ip

        info_hash = info_hash.strip()
        peer_id = peer_id.strip()
        now = self._clock()

        with self._lock:
            self._prune_locked(now)
            swarm = self._swarms.setdefault(info_hash, {})

            if event == "stopped":
                swarm.pop(peer_id, None)
            else:
                prev = swarm.get(peer_id)
                completed = (
                    event == "completed"
                    or left == 0
                    or (prev is not None and prev.completed and event != "started")
                )
                swarm[peer_id] = PeerRecord(
                    peer_id=peer_id,
                    ip=ip,
                    port=port,
                    completed=completed,
                    downloaded=downloaded,
                    uploaded=uploaded,
                    left=left,
                    last_seen=now,
                )

            complete = sum(1 for rec in swarm.values() if rec.completed)
            incomplete = len(swarm) - complete
            other_peers = [
                rec.to_announce_dict()
                for pid, rec in sorted(swarm.items())
                if pid != peer_id
            ]

            if not swarm:
                self._swarms.pop(info_hash, None)

        return {
            "interval": self.interval,
            "complete": complete,
            "incomplete": incomplete,
            "peers": other_peers,
        }

    def get_status(self) -> dict[str, Any]:
        """Return Contract 2 ``GET /status`` summary across all active swarms."""
        now = self._clock()
        with self._lock:
            self._prune_locked(now)
            swarms_out: dict[str, dict[str, int]] = {}
            for info_hash, swarm in sorted(self._swarms.items()):
                complete = sum(1 for rec in swarm.values() if rec.completed)
                total = len(swarm)
                swarms_out[info_hash] = {
                    "total_peers": total,
                    "complete": complete,
                    "incomplete": total - complete,
                }
            return {
                "total_swarms": len(swarms_out),
                "swarms": swarms_out,
            }

    def get_peers(self, info_hash: str | None = None) -> dict[str, Any]:
        """Return Contract 2 ``GET /peers`` debug view."""
        now = self._clock()
        with self._lock:
            self._prune_locked(now)
            if info_hash is not None:
                swarm = self._swarms.get(info_hash, {})
                return {
                    "info_hash": info_hash,
                    "peers": [
                        rec.to_debug_dict(now)
                        for _, rec in sorted(swarm.items())
                    ],
                }
            return {
                "swarms": {
                    ih: [rec.to_debug_dict(now) for _, rec in sorted(swarm.items())]
                    for ih, swarm in sorted(self._swarms.items())
                }
            }


class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def _make_handler(state: TrackerState, quiet: bool = False) -> type[BaseHTTPRequestHandler]:
    class TrackerRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _send_json(self, status: HTTPStatus, body: dict[str, Any]) -> None:
            raw = (json.dumps(body) + "\n").encode("utf-8")
            self.send_response(int(status))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            if parsed.path != "/announce":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                return

            try:
                content_length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid Content-Length"})
                return
            if content_length <= 0 or content_length > MAX_REQUEST_BODY_BYTES:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": f"Request body size must be between 1 and {MAX_REQUEST_BODY_BYTES} bytes"},
                )
                return

            raw_body = self.rfile.read(content_length)
            try:
                payload = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"})
                return

            remote_ip = self.client_address[0]
            try:
                response = state.handle_announce(payload, remote_ip=remote_ip)
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            self._send_json(HTTPStatus.OK, response)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            if parsed.path == "/status":
                self._send_json(HTTPStatus.OK, state.get_status())
                return
            if parsed.path == "/peers":
                qs = urllib.parse.parse_qs(parsed.query)
                ih_list = qs.get("info_hash")
                info_hash = ih_list[0] if ih_list else None
                self._send_json(HTTPStatus.OK, state.get_peers(info_hash=info_hash))
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

        def log_message(self, format: str, *args: Any) -> None:
            if not quiet:
                logger.info("tracker %s - %s", self.client_address[0], format % args)

    return TrackerRequestHandler


class TrackerServer:
    """HTTP JSON tracker server built on stdlib ``ThreadingHTTPServer``."""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 6881,
        interval: int = DEFAULT_ANNOUNCE_INTERVAL,
        peer_timeout: float = DEFAULT_PEER_TIMEOUT,
        quiet: bool = False,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.state = TrackerState(
            interval=interval,
            peer_timeout=peer_timeout,
            clock=clock,
        )
        handler_cls = _make_handler(self.state, quiet=quiet)
        self._httpd = _ReusableThreadingHTTPServer((host, port), handler_cls)
        self._thread: threading.Thread | None = None

    @property
    def server_address(self) -> tuple[str, int]:
        addr = self._httpd.server_address
        return (str(addr[0]), int(addr[1]))

    @property
    def url(self) -> str:
        host, port = self.server_address
        connect_host = "127.0.0.1" if host in ("0.0.0.0", "") else host
        return f"http://{connect_host}:{port}"

    def serve_forever(self) -> None:
        self._httpd.serve_forever()

    def start_in_thread(self) -> threading.Thread:
        """Start the tracker in a background daemon thread."""
        if self._thread is not None and self._thread.is_alive():
            return self._thread
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="p2p-tracker",
            daemon=True,
        )
        self._thread.start()
        return self._thread

    def shutdown(self) -> None:
        self._httpd.shutdown()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def close(self) -> None:
        self._httpd.server_close()

    def __enter__(self) -> TrackerServer:
        self.start_in_thread()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.shutdown()
        self.close()


def announce_to_tracker(
    tracker_url: str,
    payload: dict[str, Any],
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Send a ``POST /announce`` JSON request to ``tracker_url`` using stdlib urllib."""
    url = tracker_url.rstrip("/") + "/announce"
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))
