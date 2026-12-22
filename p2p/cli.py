"""Unified CLI for P2PTorrent (`python3 -m p2p <subcommand>`)."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import logging
import signal
import sys
import threading
from pathlib import Path
from typing import Sequence

from p2p.cs_client import run_cs_client
from p2p.cs_server import run_cs_server
from p2p.metainfo import (
    DEFAULT_CHUNK_SIZE,
    create_metainfo,
    load_metainfo,
    save_metainfo,
    sha1_file,
)
from p2p.tracker import (
    DEFAULT_ANNOUNCE_INTERVAL,
    DEFAULT_PEER_TIMEOUT,
    TrackerServer,
)


def _cmd_make_meta(args: argparse.Namespace) -> int:
    meta = create_metainfo(
        file_path=args.file,
        tracker_url=args.tracker_url,
        chunk_size=args.chunk_size,
        file_name=args.file_name,
    )
    out_path = Path(args.output) if args.output else Path(str(args.file) + ".meta.json")
    save_metainfo(meta, out_path)
    print(
        json.dumps(
            {
                "output": str(out_path),
                "file_name": meta.file_name,
                "file_size": meta.file_size,
                "chunk_size": meta.chunk_size,
                "num_chunks": meta.num_chunks,
                "file_sha1": meta.file_sha1,
                "info_hash": meta.info_hash,
                "tracker_url": meta.tracker_url,
            },
            indent=2,
        )
    )
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    meta = load_metainfo(args.meta)
    target = Path(args.file)
    if not target.is_file():
        print(f"ERROR: file not found: {target}", file=sys.stderr)
        return 1
    actual_size = target.stat().st_size
    actual_sha1 = sha1_file(target)
    ok = (actual_size == meta.file_size) and (actual_sha1 == meta.file_sha1)
    print(
        json.dumps(
            {
                "file": str(target),
                "expected_size": meta.file_size,
                "actual_size": actual_size,
                "expected_sha1": meta.file_sha1,
                "actual_sha1": actual_sha1,
                "sha1_ok": ok,
            },
            indent=2,
        )
    )
    return 0 if ok else 2


def _cmd_tracker(args: argparse.Namespace) -> int:
    server = TrackerServer(
        host=args.host,
        port=args.port,
        interval=args.interval,
        peer_timeout=args.peer_timeout,
        quiet=args.quiet,
    )
    logging.getLogger(__name__).info(
        "Tracker listening on %s:%d (interval=%ds, peer_timeout=%.1fs)",
        server.server_address[0],
        server.server_address[1],
        args.interval,
        args.peer_timeout,
    )

    stop_event = threading.Event()

    def _stop_handler(signum: int, _frame: object) -> None:
        logging.getLogger(__name__).info("Tracker received signal %d, shutting down...", signum)
        stop_event.set()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _stop_handler)
            except (ValueError, OSError):
                pass

    server.start_in_thread()
    try:
        while not stop_event.wait(timeout=0.5):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.close()
    return 0


def _cmd_cs_server(args: argparse.Namespace) -> int:
    try:
        asyncio.run(
            run_cs_server(
                file_path=args.file,
                host=args.host,
                port=args.port,
                meta_path=args.meta,
                chunk_size=args.chunk_size,
            )
        )
    except KeyboardInterrupt:
        pass
    return 0


def _cmd_cs_client(args: argparse.Namespace) -> int:
    metrics = asyncio.run(
        run_cs_client(
            host=args.host,
            port=args.port,
            output_path=args.output,
            peer_id=args.peer_id,
            meta_path=args.meta,
            metrics_out=args.metrics_out,
            timeout=args.timeout,
        )
    )
    print(json.dumps(metrics, indent=2))
    return 0 if metrics["sha1_ok"] else 2


def _register_optional_extensions(subparsers: argparse._SubParsersAction) -> None:
    """Allow Member A modules (`p2p.peer`, `p2p.algorithms`) to register CLI commands."""
    for mod_name in ("p2p.peer", "p2p.algorithms"):
        try:
            mod = importlib.import_module(mod_name)
        except ImportError:
            continue
        register_fn = getattr(mod, "register_cli", None)
        if callable(register_fn):
            register_fn(subparsers)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m p2p",
        description="P2PTorrent: BitTorrent-inspired P2P file sharing & Client-Server baseline",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO)",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # make-meta
    p_meta = subparsers.add_parser(
        "make-meta", help="Split a file into SHA-1 chunks and generate .meta.json"
    )
    p_meta.add_argument("--file", required=True, help="Path to source file")
    p_meta.add_argument(
        "--output", default=None, help="Output .meta.json path (default: <file>.meta.json)"
    )
    p_meta.add_argument(
        "--tracker-url",
        default="http://10.0.0.10:6881",
        help="Tracker base URL (default: http://10.0.0.10:6881)",
    )
    p_meta.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help=f"Chunk size in bytes (default: {DEFAULT_CHUNK_SIZE})",
    )
    p_meta.add_argument(
        "--file-name",
        default=None,
        help="Override file_name stored in metainfo",
    )
    p_meta.set_defaults(func=_cmd_make_meta)

    # verify
    p_verify = subparsers.add_parser(
        "verify", help="Verify a file's size and SHA-1 digest against a .meta.json"
    )
    p_verify.add_argument("--file", required=True, help="File to verify")
    p_verify.add_argument("--meta", required=True, help="Metainfo (.meta.json) file")
    p_verify.set_defaults(func=_cmd_verify)

    # tracker
    p_tracker = subparsers.add_parser("tracker", help="Run the HTTP JSON tracker")
    p_tracker.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    p_tracker.add_argument("--port", type=int, default=6881, help="Bind port (default: 6881)")
    p_tracker.add_argument(
        "--interval",
        type=int,
        default=DEFAULT_ANNOUNCE_INTERVAL,
        help=f"Announce interval in seconds (default: {DEFAULT_ANNOUNCE_INTERVAL})",
    )
    p_tracker.add_argument(
        "--peer-timeout",
        type=float,
        default=DEFAULT_PEER_TIMEOUT,
        help=f"Stale peer expiry in seconds (default: {DEFAULT_PEER_TIMEOUT})",
    )
    p_tracker.add_argument("--quiet", action="store_true", help="Suppress per-request logs")
    p_tracker.set_defaults(func=_cmd_tracker)

    # cs-server
    p_cs_srv = subparsers.add_parser(
        "cs-server", help="Run the concurrent TCP Client-Server baseline uploader"
    )
    p_cs_srv.add_argument("--file", required=True, help="File to serve")
    p_cs_srv.add_argument("--meta", default=None, help="Optional .meta.json to cross-check")
    p_cs_srv.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    p_cs_srv.add_argument("--port", type=int, default=7000, help="Bind port (default: 7000)")
    p_cs_srv.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help=f"Logical chunk size reported in header (default: {DEFAULT_CHUNK_SIZE})",
    )
    p_cs_srv.set_defaults(func=_cmd_cs_server)

    # cs-client
    p_cs_cli = subparsers.add_parser(
        "cs-client", help="Download a file from the Client-Server baseline uploader"
    )
    p_cs_cli.add_argument("--host", required=True, help="CS server IP/hostname")
    p_cs_cli.add_argument("--port", type=int, default=7000, help="CS server port (default: 7000)")
    p_cs_cli.add_argument("--output", required=True, help="Destination file path")
    p_cs_cli.add_argument("--meta", default=None, help="Optional .meta.json for SHA-1 cross-check")
    p_cs_cli.add_argument("--peer-id", default="cs-client", help="Client identifier for metrics")
    p_cs_cli.add_argument(
        "--metrics-out",
        default=None,
        help="Path to write Contract 5 metrics JSON atomically",
    )
    p_cs_cli.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Socket read/connect timeout in seconds (default: 120)",
    )
    p_cs_cli.set_defaults(func=_cmd_cs_client)

    _register_optional_extensions(subparsers)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    return int(args.func(args))
