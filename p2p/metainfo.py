"""Metainfo creation, serialization, and SHA-1 hashing for P2PTorrent (Contract 1)."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_CHUNK_SIZE = 262_144  # 256 KiB


def sha1_bytes(data: bytes) -> str:
    """Return the lowercase 40-character hex SHA-1 digest of ``data``."""
    return hashlib.sha1(data).hexdigest()


def sha1_file(path: str | Path, buf_size: int = 1024 * 1024) -> str:
    """Compute the lowercase hex SHA-1 digest of a file on disk."""
    hasher = hashlib.sha1()
    with open(path, "rb") as f:
        while True:
            block = f.read(buf_size)
            if not block:
                break
            hasher.update(block)
    return hasher.hexdigest()


def compute_info_hash(
    file_name: str,
    file_size: int,
    chunk_size: int,
    chunk_hashes: list[str],
) -> str:
    """Compute the deterministic swarm info_hash from canonical JSON metadata."""
    canonical_obj = {
        "file_name": file_name,
        "file_size": file_size,
        "chunk_size": chunk_size,
        "chunk_hashes": list(chunk_hashes),
    }
    canonical_bytes = json.dumps(
        canonical_obj, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha1(canonical_bytes).hexdigest()


def _is_valid_sha1_hex(value: Any) -> bool:
    if not isinstance(value, str) or len(value) != 40:
        return False
    try:
        int(value, 16)
    except ValueError:
        return False
    return value == value.lower()


@dataclass
class Metainfo:
    """Metadata describing a chunked file and its swarm (Contract 1)."""

    file_name: str
    file_size: int
    chunk_size: int
    chunk_hashes: list[str]
    file_sha1: str
    info_hash: str
    tracker_url: str

    def __post_init__(self) -> None:
        if not isinstance(self.file_name, str) or not self.file_name:
            raise ValueError("file_name must be a non-empty string")
        if not isinstance(self.file_size, int) or self.file_size < 0:
            raise ValueError("file_size must be a non-negative integer")
        if not isinstance(self.chunk_size, int) or self.chunk_size <= 0:
            raise ValueError("chunk_size must be a positive integer")
        if not isinstance(self.chunk_hashes, list):
            raise ValueError("chunk_hashes must be a list of SHA-1 hex strings")

        expected_chunks = (
            0
            if self.file_size == 0
            else (self.file_size + self.chunk_size - 1) // self.chunk_size
        )
        if len(self.chunk_hashes) != expected_chunks:
            raise ValueError(
                f"Expected {expected_chunks} chunk hashes for file_size={self.file_size} "
                f"and chunk_size={self.chunk_size}, got {len(self.chunk_hashes)}"
            )
        for i, h in enumerate(self.chunk_hashes):
            if not _is_valid_sha1_hex(h):
                raise ValueError(f"chunk_hashes[{i}] is not a valid lowercase SHA-1 hex string")
        if not _is_valid_sha1_hex(self.file_sha1):
            raise ValueError("file_sha1 is not a valid lowercase SHA-1 hex string")
        if not _is_valid_sha1_hex(self.info_hash):
            raise ValueError("info_hash is not a valid lowercase SHA-1 hex string")
        if not isinstance(self.tracker_url, str) or not self.tracker_url:
            raise ValueError("tracker_url must be a non-empty string")

    @property
    def num_chunks(self) -> int:
        return len(self.chunk_hashes)

    def chunk_length(self, index: int) -> int:
        """Return the exact byte length of chunk ``index``."""
        if index < 0 or index >= self.num_chunks:
            raise IndexError(f"Chunk index {index} out of range [0, {self.num_chunks})")
        if index == self.num_chunks - 1:
            remainder = self.file_size % self.chunk_size
            return self.chunk_size if remainder == 0 else remainder
        return self.chunk_size

    def to_dict(self) -> dict[str, Any]:
        return {
            "file_name": self.file_name,
            "file_size": self.file_size,
            "chunk_size": self.chunk_size,
            "chunk_hashes": list(self.chunk_hashes),
            "file_sha1": self.file_sha1,
            "info_hash": self.info_hash,
            "tracker_url": self.tracker_url,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any], verify_info_hash: bool = True) -> Metainfo:
        required = (
            "file_name",
            "file_size",
            "chunk_size",
            "chunk_hashes",
            "file_sha1",
            "info_hash",
            "tracker_url",
        )
        missing = [k for k in required if k not in data]
        if missing:
            raise ValueError(f"Metainfo missing required fields: {', '.join(missing)}")

        meta = cls(
            file_name=data["file_name"],
            file_size=data["file_size"],
            chunk_size=data["chunk_size"],
            chunk_hashes=list(data["chunk_hashes"]),
            file_sha1=data["file_sha1"],
            info_hash=data["info_hash"],
            tracker_url=data["tracker_url"],
        )
        if verify_info_hash:
            expected_info_hash = compute_info_hash(
                meta.file_name, meta.file_size, meta.chunk_size, meta.chunk_hashes
            )
            if meta.info_hash != expected_info_hash:
                raise ValueError(
                    f"info_hash mismatch: expected {expected_info_hash}, got {meta.info_hash}"
                )
        return meta

    def save(self, output_path: str | Path) -> Path:
        return save_metainfo(self, output_path)


def create_metainfo(
    file_path: str | Path,
    tracker_url: str,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    file_name: str | None = None,
) -> Metainfo:
    """Split ``file_path`` into fixed-size chunks and compute SHA-1 metadata."""
    if not isinstance(chunk_size, int) or chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer")
    if not isinstance(tracker_url, str) or not tracker_url.strip():
        raise ValueError("tracker_url must be a non-empty string")

    src = Path(file_path)
    if not src.is_file():
        raise FileNotFoundError(f"Input file not found: {src}")

    resolved_name = file_name if file_name is not None else src.name
    file_size = src.stat().st_size

    full_hasher = hashlib.sha1()
    chunk_hashes: list[str] = []

    with open(src, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            full_hasher.update(chunk)
            chunk_hashes.append(sha1_bytes(chunk))

    file_sha1 = full_hasher.hexdigest()
    info_hash = compute_info_hash(resolved_name, file_size, chunk_size, chunk_hashes)

    return Metainfo(
        file_name=resolved_name,
        file_size=file_size,
        chunk_size=chunk_size,
        chunk_hashes=chunk_hashes,
        file_sha1=file_sha1,
        info_hash=info_hash,
        tracker_url=tracker_url.strip(),
    )


def save_metainfo(meta: Metainfo, output_path: str | Path) -> Path:
    """Atomically write ``meta`` as UTF-8 JSON to ``output_path``."""
    dest = Path(output_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest.with_suffix(dest.suffix + ".tmp")
    content = json.dumps(meta.to_dict(), indent=2) + "\n"
    with open(tmp_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)
    os.replace(tmp_path, dest)
    return dest


def load_metainfo(path: str | Path, verify_info_hash: bool = True) -> Metainfo:
    """Load and validate a ``.meta.json`` file from disk."""
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError("Metainfo JSON root must be an object")
    return Metainfo.from_dict(data, verify_info_hash=verify_info_hash)
