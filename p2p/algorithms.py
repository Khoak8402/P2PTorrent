"""Pure BitTorrent algorithms and Kurose & Ross §2.5 bounds (Contract 4).

Functions:
  - ``select_rarest_chunk`` — Rarest-First piece selection with random tie-breaking & endgame
  - ``compute_unchoke_set`` — Tit-for-Tat choking/unchoking + optimistic unchoking
  - ``kurose_ross_bounds``  — Theoretical lower bounds for Client-Server vs. P2P
"""

from __future__ import annotations

import argparse
import random
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence


BitfieldLike = set[int] | frozenset[int] | Sequence[bool]


@dataclass(frozen=True)
class PeerRateInfo:
    """Snapshot of a neighbor's interest state and rolling transfer rates (bytes/s)."""

    peer_id: str
    interested: bool
    download_rate: float = 0.0  # bytes/sec received FROM this peer (leecher ranking)
    upload_rate: float = 0.0    # bytes/sec sent TO this peer (seeder ranking)


def _to_index_set(bf: BitfieldLike) -> set[int]:
    if isinstance(bf, (set, frozenset)):
        return set(bf)
    return {idx for idx, present in enumerate(bf) if present}


def _extract_peer_rate(entry: PeerRateInfo | Mapping[str, Any] | Any) -> PeerRateInfo:
    if isinstance(entry, PeerRateInfo):
        return entry
    if isinstance(entry, Mapping):
        return PeerRateInfo(
            peer_id=str(entry["peer_id"]),
            interested=bool(entry.get("interested", False)),
            download_rate=float(entry.get("download_rate", 0.0)),
            upload_rate=float(entry.get("upload_rate", 0.0)),
        )
    return PeerRateInfo(
        peer_id=str(getattr(entry, "peer_id")),
        interested=bool(getattr(entry, "interested", False)),
        download_rate=float(getattr(entry, "download_rate", 0.0)),
        upload_rate=float(getattr(entry, "upload_rate", 0.0)),
    )


def select_rarest_chunk(
    have: BitfieldLike,
    remote_bitfield: BitfieldLike,
    all_peer_bitfields: Iterable[BitfieldLike] | Mapping[str, BitfieldLike],
    in_flight: Iterable[int],
    rng: random.Random | None = None,
    allow_endgame: bool = False,
) -> int | None:
    """Select the rarest missing chunk available from ``remote_bitfield``.

    Breaks rarity ties randomly so peers pull distinct initial pieces from the
    initial seeder and immediately have unique chunks to trade.
    """
    have_set = _to_index_set(have)
    remote_set = _to_index_set(remote_bitfield)
    in_flight_set = set(in_flight)

    candidates = remote_set - have_set
    if not allow_endgame:
        candidates -= in_flight_set

    if not candidates:
        return None

    if isinstance(all_peer_bitfields, Mapping):
        neighbor_sets = [_to_index_set(bf) for bf in all_peer_bitfields.values()]
    else:
        neighbor_sets = [_to_index_set(bf) for bf in all_peer_bitfields]

    min_rarity: int | None = None
    rarest_candidates: list[int] = []

    for chunk_idx in candidates:
        rarity = sum(1 for nset in neighbor_sets if chunk_idx in nset)
        if min_rarity is None or rarity < min_rarity:
            min_rarity = rarity
            rarest_candidates = [chunk_idx]
        elif rarity == min_rarity:
            rarest_candidates.append(chunk_idx)

    chooser = rng if rng is not None else random
    return chooser.choice(rarest_candidates)


def compute_unchoke_set(
    peers: Iterable[PeerRateInfo | Mapping[str, Any] | Any],
    is_seeder: bool,
    regular_slots: int = 3,
    current_optimistic: str | None = None,
    rotate_optimistic: bool = False,
    rng: random.Random | None = None,
) -> tuple[set[str], str | None]:
    """Compute the unchoked peer IDs and optimistic unchoke target (BEP 3 Tit-for-Tat).

    - Leechers rank interested peers by ``download_rate`` (bytes/s received from them).
    - Seeders rank interested peers by ``upload_rate`` (bytes/s uploaded to them).
    - Equal-rate ties are broken randomly so startup and idle peers rotate fairly.
    - One additional optimistic slot unchokes a random choked, interested peer,
      rotating when ``rotate_optimistic=True`` or when the previous optimistic peer
      is no longer among the remaining choked interested peers.
    """
    if regular_slots < 0:
        raise ValueError("regular_slots must be non-negative")

    chooser = rng if rng is not None else random
    interested_peers = [
        info for info in (_extract_peer_rate(p) for p in peers) if info.interested
    ]

    if not interested_peers:
        return set(), None

    def _sort_key(info: PeerRateInfo) -> tuple[float, float]:
        primary = info.upload_rate if is_seeder else info.download_rate
        return (primary, chooser.random())

    ranked = sorted(interested_peers, key=_sort_key, reverse=True)
    regular_selected = [p.peer_id for p in ranked[:regular_slots]]
    unchoked = set(regular_selected)

    remaining_choked = [p.peer_id for p in ranked[regular_slots:]]
    new_optimistic: str | None = None

    if remaining_choked:
        if (
            not rotate_optimistic
            and current_optimistic is not None
            and current_optimistic in remaining_choked
        ):
            new_optimistic = current_optimistic
        else:
            # Prefer choosing a different peer on rotation when multiple candidates exist
            pool = remaining_choked
            if rotate_optimistic and current_optimistic in remaining_choked and len(remaining_choked) > 1:
                pool = [pid for pid in remaining_choked if pid != current_optimistic]
            new_optimistic = chooser.choice(pool)
        unchoked.add(new_optimistic)

    return unchoked, new_optimistic


def kurose_ross_bounds(
    file_size_bytes: int,
    num_peers: int,
    server_up_bps: float,
    peer_up_bps: float | Sequence[float],
    peer_down_bps: float | Sequence[float],
) -> tuple[float, float]:
    """Compute Kurose & Ross (8th ed., §2.5) minimum distribution times (D_CS, D_P2P).

    Args:
        file_size_bytes: File size F in bytes.
        num_peers: Number of downloading peers N (>= 1).
        server_up_bps: Server/seeder upload capacity u_s in bits/sec.
        peer_up_bps: Uniform peer upload rate u_i (bits/sec) or sequence of length N.
        peer_down_bps: Uniform peer download rate d_i (bits/sec) or sequence of length N.

    Returns:
        Tuple ``(d_cs_seconds, d_p2p_seconds)``.
    """
    if file_size_bytes < 0:
        raise ValueError("file_size_bytes must be non-negative")
    if num_peers <= 0:
        raise ValueError("num_peers must be positive")
    if server_up_bps <= 0:
        raise ValueError("server_up_bps must be positive")

    if isinstance(peer_up_bps, Sequence):
        if len(peer_up_bps) != num_peers:
            raise ValueError(f"Expected {num_peers} peer_up_bps values, got {len(peer_up_bps)}")
        if any(u < 0 for u in peer_up_bps):
            raise ValueError("peer_up_bps entries must be non-negative")
        sum_peer_up = float(sum(peer_up_bps))
    else:
        if peer_up_bps < 0:
            raise ValueError("peer_up_bps must be non-negative")
        sum_peer_up = float(num_peers * peer_up_bps)

    if isinstance(peer_down_bps, Sequence):
        if len(peer_down_bps) != num_peers:
            raise ValueError(f"Expected {num_peers} peer_down_bps values, got {len(peer_down_bps)}")
        if any(d <= 0 for d in peer_down_bps):
            raise ValueError("peer_down_bps entries must be positive")
        d_min = float(min(peer_down_bps))
    else:
        if peer_down_bps <= 0:
            raise ValueError("peer_down_bps must be positive")
        d_min = float(peer_down_bps)

    file_bits = float(file_size_bytes) * 8.0
    d_cs = max((num_peers * file_bits) / server_up_bps, file_bits / d_min)
    d_p2p = max(
        file_bits / server_up_bps,
        file_bits / d_min,
        (num_peers * file_bits) / (server_up_bps + sum_peer_up),
    )
    return (d_cs, d_p2p)


def _cmd_theory(args: argparse.Namespace) -> int:
    file_size = int(args.file_size)
    us_bps = float(args.server_up_mbps) * 1e6
    ui_bps = float(args.peer_up_mbps) * 1e6
    di_bps = float(args.peer_down_mbps) * 1e6

    print(
        f"Kurose & Ross §2.5 Theoretical Bounds "
        f"(F={file_size} B, u_s={args.server_up_mbps} Mbps, "
        f"u_i={args.peer_up_mbps} Mbps, d_i={args.peer_down_mbps} Mbps)\n"
    )
    print("| N Peers | D_CS Theory (s) | D_P2P Theory (s) | Theoretical Speedup |")
    print("|---:|---:|---:|---:|")
    for n in range(1, int(args.max_peers) + 1):
        d_cs, d_p2p = kurose_ross_bounds(file_size, n, us_bps, ui_bps, di_bps)
        speedup = (d_cs / d_p2p) if d_p2p > 0 else 1.0
        print(f"| {n} | {d_cs:.2f} | {d_p2p:.2f} | {speedup:.2f}x |")
    return 0


def register_cli(subparsers: argparse._SubParsersAction) -> None:
    """Register the `theory` CLI subcommand into `p2p.cli`."""
    p_th = subparsers.add_parser(
        "theory", help="Print Kurose & Ross §2.5 Client-Server vs. P2P theoretical bounds"
    )
    p_th.add_argument(
        "--file-size",
        type=int,
        default=10 * 1024 * 1024,
        help="File size in bytes (default: 10 MiB)",
    )
    p_th.add_argument(
        "--server-up-mbps",
        type=float,
        default=10.0,
        help="Server upload rate u_s in Mbit/s (default: 10)",
    )
    p_th.add_argument(
        "--peer-up-mbps",
        type=float,
        default=5.0,
        help="Peer upload rate u_i in Mbit/s (default: 5)",
    )
    p_th.add_argument(
        "--peer-down-mbps",
        type=float,
        default=20.0,
        help="Peer download rate d_i in Mbit/s (default: 20)",
    )
    p_th.add_argument(
        "--max-peers",
        type=int,
        default=6,
        help="Maximum swarm size N (default: 6)",
    )
    p_th.set_defaults(func=_cmd_theory)
