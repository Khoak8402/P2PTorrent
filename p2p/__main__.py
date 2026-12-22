"""Module entrypoint enabling `python3 -m p2p ...`."""

from __future__ import annotations

import sys

from p2p.cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
