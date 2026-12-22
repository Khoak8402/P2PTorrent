"""Concurrent TCP Client-Server baseline uploader for apples-to-apples P2P comparison."""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from pathlib import Path
from typing import Any

from p2p.metainfo import DEFAULT_CHUNK_SIZE, Metainfo, load_metainfo, sha1_file

logger = logging.getLogger(__name__)

SEND_BUFFER_BYTES = 65_536  # 64 KiB stream chunks
MAX_REQUEST_LINE_BYTES = 4_096


class CSServer:
    """Asyncio TCP server that streams a single file concurrently to N clients."""

    def __init__(
        self,
        file_path: str | Path,
        host: str = "0.0.0.0",
        port: int = 7000,
        metainfo: Metainfo | None = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> None:
        self.file_path = Path(file_path)
        if not self.file_path.is_file():
            raise FileNotFoundError(f"Server payload file not found: {self.file_path}")

        self.host = host
        self.port = port
        self.file_size = self.file_path.stat().st_size

        if metainfo is not None:
            if metainfo.file_size != self.file_size:
                raise ValueError(
                    f"File size {self.file_size} does not match metainfo file_size {metainfo.file_size}"
                )
            self.file_name = metainfo.file_name
            self.file_sha1 = metainfo.file_sha1
            self.chunk_size = metainfo.chunk_size
        else:
            self.file_name = self.file_path.name
            self.file_sha1 = sha1_file(self.file_path)
            self.chunk_size = chunk_size

        self._header_bytes = (
            json.dumps(
                {
                    "file_name": self.file_name,
                    "file_size": self.file_size,
                    "file_sha1": self.file_sha1,
                    "chunk_size": self.chunk_size,
                }
            )
            + "\n"
        ).encode("utf-8")

        self._server: asyncio.AbstractServer | None = None
        self.total_connections = 0
        self.completed_transfers = 0
        self.total_bytes_sent = 0

    @property
    def address(self) -> tuple[str, int]:
        if self._server is None or not self._server.sockets:
            return (self.host, self.port)
        sockname = self._server.sockets[0].getsockname()
        return (str(sockname[0]), int(sockname[1]))

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.total_connections += 1
        peer_addr = writer.get_extra_info("peername")
        peer_id = str(peer_addr)
        try:
            try:
                raw_req = await asyncio.wait_for(
                    reader.readline(), timeout=10.0
                )
            except asyncio.TimeoutError:
                logger.warning("cs-server timed out waiting for request from %s", peer_addr)
                return

            if raw_req:
                if len(raw_req) > MAX_REQUEST_LINE_BYTES:
                    logger.warning("cs-server oversized request from %s", peer_addr)
                    return
                try:
                    req_obj: dict[str, Any] = json.loads(raw_req.decode("utf-8"))
                    if isinstance(req_obj, dict) and isinstance(req_obj.get("peer_id"), str):
                        peer_id = req_obj["peer_id"]
                except (UnicodeDecodeError, json.JSONDecodeError):
                    pass

            logger.info("cs-server streaming %s (%d B) to %s (%s)", self.file_name, self.file_size, peer_id, peer_addr)
            writer.write(self._header_bytes)
            await writer.drain()

            bytes_sent = 0
            with open(self.file_path, "rb") as fp:
                while True:
                    block = fp.read(SEND_BUFFER_BYTES)
                    if not block:
                        break
                    writer.write(block)
                    await writer.drain()
                    bytes_sent += len(block)

            self.total_bytes_sent += bytes_sent
            self.completed_transfers += 1
            logger.info("cs-server finished %s (%d B)", peer_id, bytes_sent)
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            logger.warning("cs-server client %s disconnected mid-transfer", peer_id)
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.host,
            port=self.port,
            reuse_address=True,
        )
        host, port = self.address
        logger.info(
            "cs-server listening on %s:%d serving %s (%d B, sha1=%s)",
            host,
            port,
            self.file_path,
            self.file_size,
            self.file_sha1,
        )

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=1.0)
            except Exception:
                pass
            self._server = None


async def run_cs_server(
    file_path: str | Path,
    host: str = "0.0.0.0",
    port: int = 7000,
    meta_path: str | Path | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> None:
    """Run the Client-Server uploader until interrupted by SIGINT/SIGTERM."""
    meta = load_metainfo(meta_path) if meta_path is not None else None
    server = CSServer(
        file_path=file_path,
        host=host,
        port=port,
        metainfo=meta,
        chunk_size=chunk_size,
    )
    await server.start()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

    try:
        await stop_event.wait()
    finally:
        await server.close()
