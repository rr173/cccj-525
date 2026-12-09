"""Convenience facade for runtime UDS listen-path-set switching.

The canonical implementation lives in :mod:`hypercorn.path_manager`,
:mod:`hypercorn.path_control` and :mod:`hypercorn.path_cli`; this module
re-exports the public names under the ``path_switch`` feature name used by
some operators and verification scripts.
"""

from __future__ import annotations

from .path_control import PathControlServer
from .path_manager import (
    InvalidPathSetError,
    NoCurrentPathRetainedError,
    normalize_uds_path,
    PathBindError,
    PathSetError,
    PathSetManager,
)

__all__ = [
    "PathControlServer",
    "PathSetManager",
    "PathSetError",
    "InvalidPathSetError",
    "NoCurrentPathRetainedError",
    "PathBindError",
    "normalize_uds_path",
]
