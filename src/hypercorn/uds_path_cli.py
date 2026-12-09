"""Compatibility alias for :mod:`hypercorn.path_cli`.

Runnable as ``python -m hypercorn.uds_path_cli`` with the same arguments as
``python -m hypercorn.path_cli`` / the ``hypercorn-path`` console script.
"""

from __future__ import annotations

from .path_cli import control_request, main

if __name__ == "__main__":
    raise SystemExit(main())

__all__ = ["main", "control_request"]
