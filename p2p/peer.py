"""Asyncio BitTorrent-inspired P2P peer node (seeder & leecher).

Implements:
  - Tracker HTTP JSON announce & peer discovery (Contract 2)
  - Length-prefixed TCP peer wire protocol (Contract 3)
  - Parallel multi-peer chunk downloading with pipelining & endgame
  - Per-chunk SHA-1 verification & corrupt chunk rejection (Contract 4)
  - Rarest-First piece selection + random tie-breaking (DESIGN.md §6.1)
  - Tit-for-Tat choking/unchoking + optimistic unchoking (DESIGN.md §6.2)
  - Simultaneous dial tie-breaking & post-completion seeding (DESIGN.md §6.4–6.5)
  - Atomic Contract 5 metrics JSON output
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
import signal
import time
from collections import Counter, deque
from pathlib import Path
from typing import Any

from p2p.algorithms import PeerRateInfo, compute_unchoke_set, select_rarest_chunk
from p2p.cs_client import write_metrics_atomic
from p2p.metainfo import Metainfo, load_metainfo
from p2p.protocol import (
    MessageType,
    ProtocolError,
    decode_handshake,
    decode_index,
    decode_piece,
    encode_handshake,
    encode_index,
    encode_piece,
    read_frame,
    write_frame,
)
from p2p.storage import PieceStore, bitfield_to_set
from p2p.tracker import announce_to_tracker

logger = logging.getLogger(__name__)


class RollingRateMeter:
    """Sliding-window throughput estimator (bytes/sec) for Tit-for-Tat."""

    def __init__(self, window_sec: float = 5.0) -> None:
        self.window_sec = window_sec
        self._samples: deque[tuple[float, int]] = deque()
        self._total: int = 0

    def record(self, nbytes: int, now: float | None = None) -> None:
        if nbytes <= 0:
            return
        ts = time.monotonic() if now is None else now
        self._samples.append((ts, nbytes))
        self._total += nbytes
        self._prune(ts)

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_sec
        while self._samples and self._samples[0][0] < cutoff:
            _, old = self._samples.popleft()
            self._total -= old

    def rate(self, now: float | None = None) -> float:
        ts = time.monotonic() if now is None else now
        self._prune(ts)
        return self._total / self.window_sec


class PeerConnection:
    """Per-TCP-link state machine tracking BEP 3 flags, bitfield, rates, and queues."""

    def __init__(
        self,
        remote_peer_id: str,
        remote_host: str,
        remote_port: int,
        is_outbound: bool,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.remote_peer_id = remote_peer_id
        self.remote_host = remote_host
        self.remote_port = remote_port
        self.is_outbound = is_outbound
        self.reader = reader
        self.writer = writer
        self.write_lock = asyncio.Lock()

        # BEP 3 wire state flags
        self.am_choking: bool = True
        self.am_interested: bool = False
        self.peer_choking: bool = True
        self.peer_interested: bool = False

        self.remote_have: set[int] = set()
        self.pending_requests: dict[int, float] = {}  # chunk_index -> sent monotonic ts

        self.dl_meter = RollingRateMeter(window_sec=5.0)
        self.ul_meter = RollingRateMeter(window_sec=5.0)

        self.upload_queue: asyncio.Queue[int | None] = asyncio.Queue(maxsize=64)
        self.cancelled_uploads: set[int] = set()
        self.upload_task: asyncio.Task[None] | None = None
        self.closed: bool = False

    async def send(self, msg_type: MessageType, payload: bytes = b"") -> bool:
        if self.closed:
            return False
        async with self.write_lock:
            if self.closed:
                return False
            try:
                await write_frame(self.writer, msg_type, payload)
                return True
            except (ConnectionError, OSError, asyncio.CancelledError):
                return False

    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self.upload_queue.put_nowait(None)
        except asyncio.QueueFull:
            pass
        if self.upload_task is not None and not self.upload_task.done():
            self.upload_task.cancel()
        try:
            self.writer.close()
            await asyncio.wait_for(self.writer.wait_closed(), timeout=0.5)
        except Exception:
            pass


class PeerNode:
    """BitTorrent-inspired P2P peer (runs as seeder or leecher)."""

    def __init__(
        self,
        metainfo: Metainfo,
        file_path: str | Path,
        peer_id: str,
        mode: str = "leecher",
        host: str = "0.0.0.0",
        port: int = 0,
        tracker_url: str | None = None,
        seed_until_stopped: bool = False,
        metrics_out: str | Path | None = None,
        regular_slots: int = 3,
        pipeline_depth: int = 2,
        rechoke_interval: float = 1.5,
        optimistic_every: int = 3,
        request_timeout: float = 10.0,
        announce_interval: float | None = None,
        corrupt_once_chunk: int | None = None,
        rng_seed: int | None = None,
    ) -> None:
        if mode not in ("seeder", "leecher"):
            raise ValueError(f"mode must be 'seeder' or 'leecher', got {mode!r}")

        self.metainfo = metainfo
        self.file_path = Path(file_path)
        self.peer_id = peer_id
        self.mode = mode
        self.host = host
        self.port = port
        self.tracker_url = (tracker_url or metainfo.tracker_url).rstrip("/")
        self.seed_until_stopped = seed_until_stopped
        self.metrics_out = Path(metrics_out) if metrics_out is not None else None

        self.regular_slots = regular_slots
        self.pipeline_depth = max(1, pipeline_depth)
        self.rechoke_interval = rechoke_interval
        self.optimistic_every = max(1, optimistic_every)
        self.request_timeout = request_timeout
        self._override_announce_interval = announce_interval
        self._announce_interval: float = announce_interval if announce_interval is not None else 3.0

        # Optional test/demo fault injection: corrupt a specific chunk once on upload
        self._corrupt_once_chunk = corrupt_once_chunk
        self._corrupt_injected = False

        self.rng = random.Random(rng_seed)
        self.store = PieceStore(
            metainfo=metainfo,
            file_path=self.file_path,
            is_seeder=(mode == "seeder"),
        )

        self._server: asyncio.AbstractServer | None = None
        self._connections: dict[str, PeerConnection] = {}
        self._dialing: set[str] = set()
        self._tasks: set[asyncio.Task[Any]] = set()

        self._optimistic_peer: str | None = None
        self._rechoke_cycle: int = 0

        self.start_ts: float = 0.0
        self.end_ts: float = 0.0
        self.bytes_downloaded: int = 0
        self.bytes_uploaded: int = 0
        self.corrupt_chunks: int = 0
        self.chunks_by_peer: Counter[str] = Counter()
        self.metrics: dict[str, Any] | None = None

        self._completion_recorded: bool = False
        self.completed_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._started = False

    @property
    def address(self) -> tuple[str, int]:
        if self._server is None or not self._server.sockets:
            return (self.host, self.port)
        sockname = self._server.sockets[0].getsockname()
        return (str(sockname[0]), int(sockname[1]))

    @property
    def listen_port(self) -> int:
        return self.address[1]

    @property
    def advertise_ip(self) -> str:
        host, _ = self.address
        return "" if host in ("0.0.0.0", "") else host

    def _spawn(self, coro: Any) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        self.start_ts = time.time()

        self._server = await asyncio.start_server(
            self._handle_inbound,
            host=self.host,
            port=self.port,
            reuse_address=True,
        )
        logger.info(
            "peer %s (%s) listening on %s:%d for info_hash=%s (%d chunks)",
            self.peer_id,
            self.mode,
            self.address[0],
            self.listen_port,
            self.metainfo.info_hash[:10],
            self.metainfo.num_chunks,
        )

        # If leecher resumed an already-complete file, record completion immediately
        if self.mode == "leecher" and self.store.is_complete():
            await self._on_download_complete()

        self._spawn(self._announce_loop())
        self._spawn(self._rechoke_loop())

    async def run(self) -> dict[str, Any] | None:
        """Start peer and block until download finishes (or stopped if seeding)."""
        await self.start()
        try:
            if self.mode == "seeder" or self.seed_until_stopped:
                await self._stop_event.wait()
            else:
                done_wait = asyncio.create_task(self.completed_event.wait())
                stop_wait = asyncio.create_task(self._stop_event.wait())
                try:
                    await asyncio.wait(
                        {done_wait, stop_wait}, return_when=asyncio.FIRST_COMPLETED
                    )
                finally:
                    for t in (done_wait, stop_wait):
                        if not t.done():
                            t.cancel()
        finally:
            await self.stop()
        return self.metrics

    def request_stop(self) -> None:
        self._stop_event.set()

    async def stop(self) -> None:
        if not self._started:
            self.store.close()
            return
        self._started = False
        self._stop_event.set()

        # Best-effort "stopped" announce
        try:
            await asyncio.wait_for(self._do_announce(event="stopped"), timeout=1.5)
        except Exception:
            pass

        # Stop accepting new connections immediately
        if self._server is not None:
            self._server.close()

        # Close all active peer connections before awaiting server.wait_closed()
        # (Python 3.12+ wait_closed() waits until all accepted sockets close)
        conns = list(self._connections.values())
        self._connections.clear()
        for conn in conns:
            await conn.close()

        tasks = [t for t in list(self._tasks) if t is not asyncio.current_task()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

        if self._server is not None:
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=1.0)
            except Exception:
                pass
            self._server = None
        self.store.close()
        logger.info(
            "peer %s stopped (dl=%d B, ul=%d B, corrupt=%d)",
            self.peer_id,
            self.bytes_downloaded,
            self.bytes_uploaded,
            self.corrupt_chunks,
        )

    # ------------------------------------------------------------------
    # Tracker announce & peer discovery
    # ------------------------------------------------------------------
    async def _do_announce(self, event: str = "") -> dict[str, Any]:
        payload = {
            "info_hash": self.metainfo.info_hash,
            "peer_id": self.peer_id,
            "ip": self.advertise_ip,
            "port": self.listen_port,
            "event": event,
            "downloaded": self.bytes_downloaded,
            "uploaded": self.bytes_uploaded,
            "left": self.store.bytes_left,
        }
        return await asyncio.to_thread(
            announce_to_tracker, self.tracker_url, payload, 5.0
        )

    async def _announce_loop(self) -> None:
        first_event = "started"
        while not self._stop_event.is_set():
            try:
                resp = await self._do_announce(event=first_event)
                first_event = ""
                if self._override_announce_interval is None and "interval" in resp:
                    self._announce_interval = max(0.5, float(resp["interval"]))

                peers = resp.get("peers", [])
                for pinfo in peers:
                    remote_id = str(pinfo.get("peer_id", ""))
                    remote_ip = str(pinfo.get("ip", ""))
                    remote_port = int(pinfo.get("port", 0))
                    if not remote_id or remote_id == self.peer_id or remote_port <= 0:
                        continue
                    # Seeders do not need to dial other completed seeders
                    if self.store.is_complete() and pinfo.get("completed", False):
                        continue
                    if remote_id not in self._connections and remote_id not in self._dialing:
                        self._spawn(self._dial_peer(remote_id, remote_ip, remote_port))
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.warning("peer %s tracker announce failed: %s", self.peer_id, exc)

            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._announce_interval
                )
            except asyncio.TimeoutError:
                continue

    # ------------------------------------------------------------------
    # Connection establishment & simultaneous-dial tie-breaking
    # ------------------------------------------------------------------
    async def _dial_peer(self, expected_peer_id: str, host: str, port: int) -> None:
        if expected_peer_id in self._connections or expected_peer_id in self._dialing:
            return
        self._dialing.add(expected_peer_id)
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=5.0
            )
        except Exception as exc:
            logger.debug(
                "peer %s failed to dial %s (%s:%d): %s",
                self.peer_id,
                expected_peer_id,
                host,
                port,
                exc,
            )
            self._dialing.discard(expected_peer_id)
            return

        self._dialing.discard(expected_peer_id)
        await self._run_connection(reader, writer, is_outbound=True)

    async def _handle_inbound(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._spawn(self._run_connection(reader, writer, is_outbound=False))

    async def _run_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        is_outbound: bool,
    ) -> None:
        peername = writer.get_extra_info("peername")
        remote_host = str(peername[0]) if peername else ""
        remote_port = int(peername[1]) if peername else 0
        conn: PeerConnection | None = None

        try:
            # Exchange HANDSHAKE
            hs_payload = encode_handshake(
                info_hash=self.metainfo.info_hash,
                peer_id=self.peer_id,
                listen_port=self.listen_port,
            )
            await write_frame(writer, MessageType.HANDSHAKE, hs_payload)
            frame = await read_frame(reader, timeout=10.0)
            if frame is None:
                return
            msg_type, payload = frame
            if msg_type != MessageType.HANDSHAKE:
                raise ProtocolError(f"Expected HANDSHAKE, got {msg_type}")
            hs = decode_handshake(payload)
            if hs["info_hash"] != self.metainfo.info_hash:
                raise ProtocolError("HANDSHAKE info_hash mismatch")

            remote_id = str(hs["peer_id"])
            if remote_id == self.peer_id:
                return

            conn = PeerConnection(
                remote_peer_id=remote_id,
                remote_host=remote_host,
                remote_port=int(hs["listen_port"]),
                is_outbound=is_outbound,
                reader=reader,
                writer=writer,
            )

            # Simultaneous dial tie-breaking (DESIGN.md §6.4):
            # Keep the connection initiated by the lexicographically smaller peer_id.
            existing = self._connections.get(remote_id)
            if existing is not None and not existing.closed:
                if existing.is_outbound == conn.is_outbound:
                    await existing.close()
                    self._connections[remote_id] = conn
                else:
                    new_wins = (self.peer_id < remote_id and conn.is_outbound) or (
                        self.peer_id > remote_id and not conn.is_outbound
                    )
                    if new_wins:
                        await existing.close()
                        self._connections[remote_id] = conn
                    else:
                        await conn.close()
                        conn = None
                        return
            else:
                self._connections[remote_id] = conn

            logger.debug(
                "peer %s connected to %s (%s)",
                self.peer_id,
                remote_id,
                "outbound" if is_outbound else "inbound",
            )

            conn.upload_task = self._spawn(self._upload_loop(conn))

            # Send our current BITFIELD immediately
            await conn.send(MessageType.BITFIELD, self.store.bitfield_bytes())

            # Main message loop
            while not self._stop_event.is_set() and not conn.closed:
                frame = await read_frame(reader)
                if frame is None:
                    break
                mtype, mpayload = frame
                await self._dispatch_message(conn, mtype, mpayload)
        except asyncio.CancelledError:
            pass
        except (ProtocolError, ConnectionError, OSError, asyncio.TimeoutError) as exc:
            logger.debug("peer %s connection error (%s): %s", self.peer_id, remote_host, exc)
        finally:
            if conn is not None:
                if self._connections.get(conn.remote_peer_id) is conn:
                    del self._connections[conn.remote_peer_id]
                had_pending = bool(conn.pending_requests)
                conn.pending_requests.clear()
                await conn.close()
                if had_pending and not self._stop_event.is_set():
                    await self._schedule_all_requests()
            else:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # Message dispatch & upload worker
    # ------------------------------------------------------------------
    async def _dispatch_message(
        self, conn: PeerConnection, msg_type: MessageType, payload: bytes
    ) -> None:
        if msg_type == MessageType.KEEPALIVE:
            return

        if msg_type == MessageType.CHOKE:
            conn.peer_choking = True
            if conn.pending_requests:
                conn.pending_requests.clear()
                await self._schedule_all_requests()
            return

        if msg_type == MessageType.UNCHOKE:
            conn.peer_choking = False
            await self._schedule_requests(conn)
            return

        if msg_type == MessageType.INTERESTED:
            conn.peer_interested = True
            # DESIGN.md §6.2: Unchoke immediately if free slots exist
            unchoked_count = sum(
                1
                for c in self._connections.values()
                if not c.closed and not c.am_choking and c.peer_interested
            )
            if conn.am_choking and unchoked_count < (self.regular_slots + 1):
                conn.am_choking = False
                await conn.send(MessageType.UNCHOKE)
                logger.debug("peer %s immediately unchoked %s", self.peer_id, conn.remote_peer_id)
            return

        if msg_type == MessageType.NOT_INTERESTED:
            conn.peer_interested = False
            return

        if msg_type == MessageType.BITFIELD:
            conn.remote_have = bitfield_to_set(payload, self.metainfo.num_chunks)
            await self._update_interest(conn)
            if not conn.peer_choking:
                await self._schedule_requests(conn)
            return

        if msg_type == MessageType.HAVE:
            chunk_idx = decode_index(payload)
            if 0 <= chunk_idx < self.metainfo.num_chunks:
                conn.remote_have.add(chunk_idx)
                await self._update_interest(conn)
                if not conn.peer_choking:
                    await self._schedule_requests(conn)
            return

        if msg_type == MessageType.REQUEST:
            chunk_idx = decode_index(payload)
            if conn.am_choking:
                return
            if 0 <= chunk_idx < self.metainfo.num_chunks and self.store.has_chunk(chunk_idx):
                conn.cancelled_uploads.discard(chunk_idx)
                try:
                    conn.upload_queue.put_nowait(chunk_idx)
                except asyncio.QueueFull:
                    pass
            return

        if msg_type == MessageType.CANCEL:
            chunk_idx = decode_index(payload)
            conn.cancelled_uploads.add(chunk_idx)
            return

        if msg_type == MessageType.PIECE:
            chunk_idx, data = decode_piece(payload)
            conn.pending_requests.pop(chunk_idx, None)
            conn.dl_meter.record(len(data))

            if self.store.has_chunk(chunk_idx):
                await self._schedule_requests(conn)
                return

            accepted = self.store.write_chunk(chunk_idx, data)
            if not accepted:
                self.corrupt_chunks += 1
                logger.warning(
                    "peer %s rejected corrupt chunk %d from %s (corrupt_total=%d)",
                    self.peer_id,
                    chunk_idx,
                    conn.remote_peer_id,
                    self.corrupt_chunks,
                )
                await self._schedule_all_requests()
                return

            self.bytes_downloaded += len(data)
            self.chunks_by_peer[conn.remote_peer_id] += 1

            # Cancel duplicate endgame requests on other peers & broadcast HAVE
            have_payload = encode_index(chunk_idx)
            cancel_payload = have_payload
            for other in list(self._connections.values()):
                if other.closed:
                    continue
                if other is not conn and chunk_idx in other.pending_requests:
                    other.pending_requests.pop(chunk_idx, None)
                    await other.send(MessageType.CANCEL, cancel_payload)
                await other.send(MessageType.HAVE, have_payload)
                await self._update_interest(other)

            if self.store.is_complete():
                await self._on_download_complete()
            else:
                await self._schedule_all_requests()

    async def _upload_loop(self, conn: PeerConnection) -> None:
        try:
            while not self._stop_event.is_set() and not conn.closed:
                chunk_idx = await conn.upload_queue.get()
                if chunk_idx is None or conn.closed:
                    break
                if conn.am_choking or chunk_idx in conn.cancelled_uploads:
                    conn.cancelled_uploads.discard(chunk_idx)
                    continue
                if not self.store.has_chunk(chunk_idx):
                    continue

                data = self.store.read_chunk(chunk_idx)
                if (
                    self._corrupt_once_chunk is not None
                    and not self._corrupt_injected
                    and chunk_idx == self._corrupt_once_chunk
                    and len(data) > 0
                ):
                    self._corrupt_injected = True
                    tampered = bytearray(data)
                    tampered[0] ^= 0xFF
                    data = bytes(tampered)
                    logger.info(
                        "peer %s injecting single-bit corruption on chunk %d to %s",
                        self.peer_id,
                        chunk_idx,
                        conn.remote_peer_id,
                    )

                ok = await conn.send(MessageType.PIECE, encode_piece(chunk_idx, data))
                if not ok:
                    break
                self.bytes_uploaded += len(data)
                conn.ul_meter.record(len(data))
        except asyncio.CancelledError:
            pass

    # ------------------------------------------------------------------
    # Interest, Rarest-First scheduling & Tit-for-Tat rechoking
    # ------------------------------------------------------------------
    async def _update_interest(self, conn: PeerConnection) -> None:
        if conn.closed:
            return
        if self.store.is_complete():
            want = False
        else:
            want = bool(conn.remote_have - self.store.have_set())
        if want != conn.am_interested:
            conn.am_interested = want
            await conn.send(
                MessageType.INTERESTED if want else MessageType.NOT_INTERESTED
            )

    def _global_in_flight(self) -> set[int]:
        in_flight: set[int] = set()
        for c in self._connections.values():
            if not c.closed:
                in_flight.update(c.pending_requests.keys())
        return in_flight

    async def _schedule_requests(self, conn: PeerConnection) -> None:
        if conn.closed or conn.peer_choking or self.store.is_complete():
            return

        have_set = self.store.have_set()
        all_bitfields = [
            c.remote_have for c in self._connections.values() if not c.closed
        ]

        while (
            not conn.closed
            and not conn.peer_choking
            and not self.store.is_complete()
            and len(conn.pending_requests) < self.pipeline_depth
        ):
            remaining = self.metainfo.num_chunks - len(have_set)
            global_flight = self._global_in_flight()
            chosen = select_rarest_chunk(
                have=have_set,
                remote_bitfield=conn.remote_have,
                all_peer_bitfields=all_bitfields,
                in_flight=global_flight,
                rng=self.rng,
                allow_endgame=False,
            )

            # Endgame mode on last <= 2 chunks: allow duplicate request across peers,
            # but never duplicate an already-pending chunk on the same connection.
            if chosen is None and remaining <= 2:
                chosen = select_rarest_chunk(
                    have=have_set,
                    remote_bitfield=conn.remote_have - set(conn.pending_requests.keys()),
                    all_peer_bitfields=all_bitfields,
                    in_flight=set(),
                    rng=self.rng,
                    allow_endgame=True,
                )

            if chosen is None:
                break

            conn.pending_requests[chosen] = time.monotonic()
            ok = await conn.send(MessageType.REQUEST, encode_index(chosen))
            if not ok:
                conn.pending_requests.pop(chosen, None)
                break

    async def _schedule_all_requests(self) -> None:
        if self.store.is_complete():
            return
        conns = [c for c in self._connections.values() if not c.closed and not c.peer_choking]
        self.rng.shuffle(conns)
        for conn in conns:
            await self._schedule_requests(conn)

    async def _rechoke_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self.rechoke_interval
                )
                return
            except asyncio.TimeoutError:
                pass

            now = time.monotonic()

            # 1. Evict timed-out in-flight requests so stalled peers never block completion
            evicted = False
            for conn in list(self._connections.values()):
                if conn.closed:
                    continue
                stale = [
                    idx
                    for idx, ts in conn.pending_requests.items()
                    if (now - ts) >= self.request_timeout
                ]
                for idx in stale:
                    conn.pending_requests.pop(idx, None)
                    evicted = True
            if evicted:
                await self._schedule_all_requests()

            # 2. Tit-for-Tat choking / optimistic unchoking
            self._rechoke_cycle += 1
            rotate_opt = (self._rechoke_cycle % self.optimistic_every) == 0

            rate_infos = [
                PeerRateInfo(
                    peer_id=c.remote_peer_id,
                    interested=c.peer_interested,
                    download_rate=c.dl_meter.rate(now),
                    upload_rate=c.ul_meter.rate(now),
                )
                for c in self._connections.values()
                if not c.closed
            ]

            new_unchoked, new_opt = compute_unchoke_set(
                peers=rate_infos,
                is_seeder=self.store.is_complete(),
                regular_slots=self.regular_slots,
                current_optimistic=self._optimistic_peer,
                rotate_optimistic=rotate_opt,
                rng=self.rng,
            )
            self._optimistic_peer = new_opt

            for conn in list(self._connections.values()):
                if conn.closed:
                    continue
                should_unchoke = conn.remote_peer_id in new_unchoked
                if should_unchoke and conn.am_choking:
                    conn.am_choking = False
                    await conn.send(MessageType.UNCHOKE)
                    logger.info(
                        "peer %s UNCHOKE -> %s (dl=%.1f KB/s, ul=%.1f KB/s, opt=%s)",
                        self.peer_id,
                        conn.remote_peer_id,
                        conn.dl_meter.rate(now) / 1024.0,
                        conn.ul_meter.rate(now) / 1024.0,
                        conn.remote_peer_id == new_opt,
                    )
                elif not should_unchoke and not conn.am_choking:
                    conn.am_choking = True
                    await conn.send(MessageType.CHOKE)
                    logger.info(
                        "peer %s CHOKE   -> %s (dl=%.1f KB/s, ul=%.1f KB/s)",
                        self.peer_id,
                        conn.remote_peer_id,
                        conn.dl_meter.rate(now) / 1024.0,
                        conn.ul_meter.rate(now) / 1024.0,
                    )

    # ------------------------------------------------------------------
    # Completion & Contract 5 metrics
    # ------------------------------------------------------------------
    async def _on_download_complete(self) -> None:
        if self._completion_recorded:
            return
        self._completion_recorded = True

        sha1_ok = self.store.verify_full_file()
        self.end_ts = time.time()
        elapsed_sec = round(max(0.0, self.end_ts - self.start_ts), 6)

        self.metrics = {
            "peer_id": self.peer_id,
            "file_size": self.metainfo.file_size,
            "start_ts": round(self.start_ts, 6),
            "end_ts": round(self.end_ts, 6),
            "elapsed_sec": elapsed_sec,
            "sha1_ok": sha1_ok,
            "bytes_downloaded": self.bytes_downloaded,
            "bytes_uploaded": self.bytes_uploaded,
            "corrupt_chunks": self.corrupt_chunks,
            "chunks_by_peer": dict(sorted(self.chunks_by_peer.items())),
        }

        if self.metrics_out is not None:
            write_metrics_atomic(self.metrics, self.metrics_out)

        logger.info(
            "peer %s COMPLETED %d B in %.3fs (sha1_ok=%s, ul=%d B, corrupt=%d, sources=%s)",
            self.peer_id,
            self.metainfo.file_size,
            elapsed_sec,
            sha1_ok,
            self.bytes_uploaded,
            self.corrupt_chunks,
            self.metrics["chunks_by_peer"],
        )

        # Notify tracker that this peer is now a seeder
        try:
            await self._do_announce(event="completed")
        except Exception as exc:
            logger.debug("peer %s completed announce failed: %s", self.peer_id, exc)

        self.completed_event.set()


async def run_peer_cli(args: argparse.Namespace) -> int:
    meta = load_metainfo(args.meta)
    node = PeerNode(
        metainfo=meta,
        file_path=args.file,
        peer_id=args.peer_id,
        mode=args.mode,
        host=args.host,
        port=args.port,
        tracker_url=args.tracker_url,
        seed_until_stopped=args.seed_until_stopped,
        metrics_out=args.metrics_out,
        regular_slots=args.regular_slots,
        pipeline_depth=args.pipeline_depth,
        rechoke_interval=args.rechoke_interval,
        optimistic_every=args.optimistic_every,
        request_timeout=args.request_timeout,
        announce_interval=args.announce_interval,
        corrupt_once_chunk=args.corrupt_once_chunk,
    )

    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, node.request_stop)
            except NotImplementedError:
                pass

    metrics = await node.run()
    if metrics is not None:
        print(json.dumps(metrics, indent=2))
        return 0 if metrics["sha1_ok"] else 2
    return 0


def _cmd_peer(args: argparse.Namespace) -> int:
    try:
        return asyncio.run(run_peer_cli(args))
    except KeyboardInterrupt:
        return 0


def register_cli(subparsers: argparse._SubParsersAction) -> None:
    """Register the `peer` CLI subcommand into `p2p.cli`."""
    p = subparsers.add_parser(
        "peer", help="Run a P2P peer node (seeder or leecher)"
    )
    p.add_argument(
        "--mode",
        choices=("seeder", "leecher"),
        required=True,
        help="Run as initial seeder or downloading leecher",
    )
    p.add_argument("--meta", required=True, help="Path to .meta.json")
    p.add_argument("--file", required=True, help="Source (seeder) or destination (leecher) file")
    p.add_argument("--peer-id", required=True, help="Unique peer identifier")
    p.add_argument("--host", default="0.0.0.0", help="Bind/advertise IP (default: 0.0.0.0)")
    p.add_argument("--port", type=int, default=6900, help="TCP listen port (default: 6900)")
    p.add_argument(
        "--tracker-url",
        default=None,
        help="Override tracker_url from .meta.json",
    )
    p.add_argument(
        "--seed-until-stopped",
        action="store_true",
        help="Keep seeding after completion until SIGINT/SIGTERM",
    )
    p.add_argument(
        "--metrics-out",
        default=None,
        help="Write Contract 5 completion metrics JSON atomically",
    )
    p.add_argument(
        "--regular-slots",
        type=int,
        default=3,
        help="Tit-for-Tat regular unchoke slots (default: 3)",
    )
    p.add_argument(
        "--pipeline-depth",
        type=int,
        default=2,
        help="Max in-flight chunk requests per unchoked peer (default: 2)",
    )
    p.add_argument(
        "--rechoke-interval",
        type=float,
        default=1.5,
        help="Tit-for-Tat rechoke interval in seconds (default: 1.5)",
    )
    p.add_argument(
        "--optimistic-every",
        type=int,
        default=3,
        help="Rotate optimistic unchoke every K rechoke cycles (default: 3)",
    )
    p.add_argument(
        "--request-timeout",
        type=float,
        default=10.0,
        help="Timeout before releasing an in-flight chunk request (default: 10.0)",
    )
    p.add_argument(
        "--announce-interval",
        type=float,
        default=None,
        help="Optional override for tracker announce interval (seconds)",
    )
    p.add_argument(
        "--corrupt-once-chunk",
        type=int,
        default=None,
        help="Demo/test helper: flip 1 bit the first time this chunk index is uploaded",
    )
    p.set_defaults(func=_cmd_peer)
