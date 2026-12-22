"""Random-access chunk storage, SHA-1 verification, and MSB-first bitfields (Contract 4)."""

from __future__ import annotations

import hashlib
import threading
from pathlib import Path
from typing import Iterable

from p2p.metainfo import Metainfo, sha1_bytes


def bitfield_byte_length(num_chunks: int) -> int:
    """Return the byte length required to pack ``num_chunks`` bits."""
    if num_chunks < 0:
        raise ValueError("num_chunks must be non-negative")
    return (num_chunks + 7) // 8


def pack_bitfield(have: list[bool] | set[int] | Iterable[bool], num_chunks: int) -> bytes:
    """Pack chunk ownership into MSB-first bytes (BEP 3 / Contract 3).

    Chunk 0 is bit 7 (0x80) of byte 0; unused trailing bits in the last byte are 0.
    Accepts either a sequence of booleans of length ``num_chunks`` or a ``set[int]``
    of owned chunk indices.
    """
    nbytes = bitfield_byte_length(num_chunks)
    buf = bytearray(nbytes)

    if isinstance(have, set):
        for idx in have:
            if idx < 0 or idx >= num_chunks:
                raise IndexError(f"Chunk index {idx} out of range [0, {num_chunks})")
            buf[idx // 8] |= 0x80 >> (idx % 8)
        return bytes(buf)

    have_list = list(have)
    if len(have_list) != num_chunks:
        raise ValueError(f"Expected {num_chunks} boolean entries, got {len(have_list)}")
    for idx, present in enumerate(have_list):
        if present:
            buf[idx // 8] |= 0x80 >> (idx % 8)
    return bytes(buf)


def unpack_bitfield(data: bytes, num_chunks: int) -> list[bool]:
    """Unpack MSB-first bitfield bytes into a ``list[bool]`` of length ``num_chunks``."""
    expected_len = bitfield_byte_length(num_chunks)
    if len(data) != expected_len:
        raise ValueError(
            f"Invalid bitfield length: expected {expected_len} bytes for "
            f"{num_chunks} chunks, got {len(data)}"
        )

    spare_bits = expected_len * 8 - num_chunks
    if spare_bits > 0 and nbytes_nonzero_trailing(data[-1], spare_bits):
        raise ValueError("Bitfield has non-zero spare trailing bits")

    result = [False] * num_chunks
    for idx in range(num_chunks):
        if data[idx // 8] & (0x80 >> (idx % 8)):
            result[idx] = True
    return result


def nbytes_nonzero_trailing(last_byte: int, spare_bits: int) -> bool:
    mask = (1 << spare_bits) - 1
    return (last_byte & mask) != 0


def bitfield_to_set(data: bytes, num_chunks: int) -> set[int]:
    """Unpack MSB-first bitfield bytes into a set of owned chunk indices."""
    bits = unpack_bitfield(data, num_chunks)
    return {idx for idx, present in enumerate(bits) if present}


class PieceStore:
    """Thread-safe random-access file store for verified fixed-size chunks.

    Contract 4 public API:
      - ``read_chunk(index: int) -> bytes``
      - ``write_chunk(index: int, data: bytes) -> bool``
      - ``bitfield_bytes() -> bytes``
      - ``is_complete() -> bool``
      - ``verify_full_file() -> bool``
      - ``close() -> None``
    """

    def __init__(
        self,
        metainfo: Metainfo,
        file_path: str | Path,
        is_seeder: bool = False,
    ) -> None:
        self.metainfo = metainfo
        self.file_path = Path(file_path)
        self.is_seeder = is_seeder
        self._lock = threading.RLock()
        self._have: list[bool] = [False] * metainfo.num_chunks
        self._closed = False

        if is_seeder:
            if not self.file_path.is_file():
                raise FileNotFoundError(f"Seeder file not found: {self.file_path}")
            actual_size = self.file_path.stat().st_size
            if actual_size != metainfo.file_size:
                raise ValueError(
                    f"Seeder file size mismatch: expected {metainfo.file_size}, got {actual_size}"
                )
            self._fp = open(self.file_path, "rb")
            try:
                self._scan_existing_chunks()
                if not self.is_complete() or not self.verify_full_file():
                    raise ValueError(
                        f"Seeder file failed SHA-1 integrity check: {self.file_path}"
                    )
            except Exception:
                self._fp.close()
                self._closed = True
                raise
        else:
            self.file_path.parent.mkdir(parents=True, exist_ok=True)
            existed_with_exact_size = (
                self.file_path.is_file()
                and self.file_path.stat().st_size == metainfo.file_size
            )
            if existed_with_exact_size:
                self._fp = open(self.file_path, "r+b")
                self._scan_existing_chunks()
            else:
                self._fp = open(self.file_path, "w+b")
                self._fp.truncate(metainfo.file_size)
                self._fp.flush()

    def _ensure_open(self) -> None:
        if self._closed:
            raise ValueError("PieceStore is closed")

    def _validate_index(self, index: int) -> None:
        if index < 0 or index >= self.metainfo.num_chunks:
            raise IndexError(
                f"Chunk index {index} out of range [0, {self.metainfo.num_chunks})"
            )

    def _scan_existing_chunks(self) -> None:
        for idx in range(self.metainfo.num_chunks):
            expected_len = self.metainfo.chunk_length(idx)
            self._fp.seek(idx * self.metainfo.chunk_size)
            data = self._fp.read(expected_len)
            if len(data) == expected_len and sha1_bytes(data) == self.metainfo.chunk_hashes[idx]:
                self._have[idx] = True

    @property
    def num_chunks(self) -> int:
        return self.metainfo.num_chunks

    @property
    def have(self) -> list[bool]:
        """Return a shallow copy of the chunk ownership flags."""
        with self._lock:
            return list(self._have)

    def have_set(self) -> set[int]:
        """Return the set of owned chunk indices."""
        with self._lock:
            return {idx for idx, present in enumerate(self._have) if present}

    def has_chunk(self, index: int) -> bool:
        self._validate_index(index)
        with self._lock:
            return self._have[index]

    @property
    def completed_chunks(self) -> int:
        with self._lock:
            return sum(1 for present in self._have if present)

    def missing_chunks(self) -> list[int]:
        with self._lock:
            return [idx for idx, present in enumerate(self._have) if not present]

    @property
    def bytes_downloaded(self) -> int:
        with self._lock:
            return sum(
                self.metainfo.chunk_length(idx)
                for idx, present in enumerate(self._have)
                if present
            )

    @property
    def bytes_left(self) -> int:
        return self.metainfo.file_size - self.bytes_downloaded

    def read_chunk(self, index: int) -> bytes:
        """Read verified chunk ``index`` from disk."""
        self._validate_index(index)
        with self._lock:
            self._ensure_open()
            if not self._have[index]:
                raise KeyError(f"Chunk {index} is not available in PieceStore")
            expected_len = self.metainfo.chunk_length(index)
            self._fp.seek(index * self.metainfo.chunk_size)
            data = self._fp.read(expected_len)
            if len(data) != expected_len:
                raise IOError(
                    f"Short read on chunk {index}: expected {expected_len}, got {len(data)}"
                )
            return data

    def write_chunk(self, index: int, data: bytes) -> bool:
        """Verify chunk length and SHA-1; write to disk and return True if valid.

        Returns False without modifying disk if length or SHA-1 mismatches.
        """
        self._validate_index(index)
        expected_len = self.metainfo.chunk_length(index)
        if len(data) != expected_len:
            return False
        if sha1_bytes(data) != self.metainfo.chunk_hashes[index]:
            return False

        with self._lock:
            self._ensure_open()
            if self.is_seeder:
                raise IOError("Cannot write chunks to a read-only seeder PieceStore")
            self._fp.seek(index * self.metainfo.chunk_size)
            self._fp.write(data)
            self._have[index] = True
            if all(self._have):
                self._fp.flush()
            return True

    def bitfield_bytes(self) -> bytes:
        """Return MSB-first packed bitfield bytes for currently owned chunks."""
        with self._lock:
            return pack_bitfield(self._have, self.metainfo.num_chunks)

    def is_complete(self) -> bool:
        """Return True iff every chunk in the file has been verified and stored."""
        with self._lock:
            return all(self._have)

    def verify_full_file(self) -> bool:
        """Verify file size and full-file SHA-1 against ``metainfo.file_sha1``."""
        with self._lock:
            self._ensure_open()
            self._fp.flush()
            self._fp.seek(0, 2)
            size = self._fp.tell()
            if size != self.metainfo.file_size:
                return False
            self._fp.seek(0)
            hasher = hashlib.sha1()
            while True:
                block = self._fp.read(1024 * 1024)
                if not block:
                    break
                hasher.update(block)
            return hasher.hexdigest() == self.metainfo.file_sha1

    def flush(self) -> None:
        with self._lock:
            if not self._closed:
                self._fp.flush()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                try:
                    self._fp.flush()
                finally:
                    self._fp.close()
                    self._closed = True

    def __enter__(self) -> PieceStore:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
