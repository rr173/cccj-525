"""Alias module for :mod:`hypercorn.mount_cli` (``hypercorn-mounts``)."""

from __future__ import annotations

from .mount_cli import build_parser, control_request, DEFAULT_SOCKET_ENV, main, UnixHTTPConnection

__all__ = (
    "DEFAULT_SOCKET_ENV",
    "UnixHTTPConnection",
    "build_parser",
    "control_request",
    "main",
)

if __name__ == "__main__":
    raise SystemExit(main())
