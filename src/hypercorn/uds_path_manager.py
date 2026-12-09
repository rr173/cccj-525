"""Compatibility alias for :mod:`hypercorn.path_manager`.

The canonical implementation is :class:`hypercorn.path_manager.PathSetManager`;
this module exposes the same API under the ``uds_path_manager`` feature name.
"""

from __future__ import annotations

from .path_manager import (
    InvalidPathSetError,
    NoCurrentPathRetainedError,
    normalize_uds_path,
    PathBindError,
    PathListener,
    PathManager,
    PathSetError,
    PathSetManager,
    UDSPathManager,
)

__all__ = [
    "PathSetManager",
    "PathManager",
    "UDSPathManager",
    "PathListener",
    "PathSetError",
    "InvalidPathSetError",
    "NoCurrentPathRetainedError",
    "PathBindError",
    "normalize_uds_path",
]
