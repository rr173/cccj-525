"""Compatibility alias for :mod:`hypercorn.path_control`."""

from __future__ import annotations

from .path_control import PathControlServer, UDSPathControlServer

__all__ = ["PathControlServer", "UDSPathControlServer"]
