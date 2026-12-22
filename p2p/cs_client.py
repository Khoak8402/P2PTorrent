"""TCP Client-Server baseline downloader with SHA-1 verification and Contract 5 metrics."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from p2p.metainfo import DEFAULT_CHUNK_SIZE, Metainfo, load_metainfo

logger = logging.getLogger(__name__)

RECV_BUFFER_BYTES = 65_536


def write_metrics_atomic(metrics: dict[str, Any], metrics_path: str | Path) -> Path:
    """Atomically write Contract 5 metrics JSON to ``metrics_path``."""
    dest = Path(metrics_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest.with_suffix(dest.suffix + ".tmp")
    content = json.dumps(metrics, indent=2) + "\n"
    with open(tmp_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)
    os.replace(tmp_path, dest)
    return dest


async def download_from_cs_server(
    host: str,
    port: int,
    output_path: str | Path,
    peer_id: str = "cs-client",
    metainfo: Metainfo | None = None,
    metrics_out: str | Path | None = None,
    timeout: float = 120.0,
) -> dict[str, Any]:
    """Download a file from ``CSServer``, verify SHA-1, and return Contract 5 metrics."""
    dest = Path(output_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = dest.with_suffix(dest.suffix + ".part")

    start_ts = time.time()
    bytes_downloaded = 0
    expected_size = metainfo.file_size if metainfo is not None else 0
    expected_sha1 = metainfo.file_sha1 if metainfo is not None else ""
    chunk_size = metainfo.chunk_size if metainfo is not None else DEFAULT_CHUNK_SIZE
    sha1_ok = False

    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port), timeout=timeout
    )
    try:
        req_line = (json.dumps({"peer_id": peer_id}) + "\n").encode("utf-8")
        writer.write(req_line)
        await writer.drain()

        header_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not header_line:
            raise ConnectionError("Server closed connection before sending header")

        header = json.loads(header_line.decode("utf-8"))
        server_file_size = int(header["file_size"])
        server_file_sha1 = str(header["file_sha1"])
        chunk_size = int(header.get("chunk_size", chunk_size))

        if metainfo is not None:
            if server_file_size != metainfo.file_size:
                raise ValueError(
                    f"Server file_size ({server_file_size}) != metainfo ({metainfo.file_size})"
                )
            if server_file_sha1 != metainfo.file_sha1:
                raise ValueError(
                    f"Server file_sha1 ({server_file_sha1}) != metainfo ({metainfo.file_sha1})"
                )
        else:
            expected_size = server_file_size
            expected_sha1 = server_file_sha1

        hasher = hashlib.sha1()
        with open(tmp_dest, "wb") as fp:
            remaining = expected_size
            while remaining > 0:
                to_read = min(RECV_BUFFER_BYTES, remaining)
                data = await asyncio.wait_for(reader.read(to_read), timeout=timeout)
                if not data:
                    raise ConnectionError(
                        f"Unexpected EOF after {bytes_downloaded}/{expected_size} bytes"
                    )
                fp.write(data)
                hasher.update(data)
                bytes_downloaded += len(data)
                remaining -= len(data)
            fp.flush()

        actual_sha1 = hasher.hexdigest()
        sha1_ok = (bytes_downloaded == expected_size) and (actual_sha1 == expected_sha1)
        os.replace(tmp_dest, dest)
    except Exception:
        if tmp_dest.exists():
            try:
                tmp_dest.unlink()
            except OSError:
                pass
        raise
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    end_ts = time.time()
    elapsed_sec = round(max(0.0, end_ts - start_ts), 6)
    num_chunks = (
        0
        if expected_size == 0
        else (expected_size + chunk_size - 1) // chunk_size
    )

    metrics: dict[str, Any] = {
        "peer_id": peer_id,
        "file_size": expected_size,
        "start_ts": round(start_ts, 6),
        "end_ts": round(end_ts, 6),
        "elapsed_sec": elapsed_sec,
        "sha1_ok": sha1_ok,
        "bytes_downloaded": bytes_downloaded,
        "bytes_uploaded": 0,
        "corrupt_chunks": 0,
        "chunks_by_peer": {"cs-server": num_chunks},
    }

    if metrics_out is not None:
        write_metrics_atomic(metrics, metrics_out)

    logger.info(
        "cs-client %s finished %d B in %.3fs (sha1_ok=%s)",
        peer_id,
        bytes_downloaded,
        elapsed_sec,
        sha1_ok,
    )
    return metrics


async def run_cs_client(
    host: str,
    port: int,
    output_path: str | Path,
    peer_id: str = "cs-client",
    meta_path: str | Path | None = None,
    metrics_out: str | Path | None = None,
    timeout: float = 120.0,
) -> dict[str, Any]:
    """Load optional metainfo and download the file from ``CSServer``."""
    meta = load_metainfo(meta_path) if meta_path is not None else None
    return await download_from_cs_server(
        host=host,
        port=port,
        output_path=output_path,
        peer_id=peer_id,
        metainfo=meta,
        metrics_out=metrics_out,
        timeout=timeout,
    )
