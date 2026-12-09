"""Public entry point for runtime UDS listen-path-set switching.

This module re-exports the implementation in
:mod:`hypercorn.path_manager`, :mod:`hypercorn.path_control` and
:mod:`hypercorn.path_cli` under the shorter ``hypercorn.paths`` name,
mirroring :mod:`hypercorn.mounts` for the mount-switch feature.
"""

from __future__ import annotations

from .path_cli import control_request, main as cli_main
from .path_control import PathControlServer
from .path_manager import (
    InvalidPathSetError,
    NoCurrentPathRetainedError,
    normalize_uds_path,
    PathBindError,
    PathListener,
    PathManager,
    PathSetError,
    PathSetManager,
)

__all__ = [
    "PathSetManager",
    "PathManager",
    "PathListener",
    "PathControlServer",
    "PathSetError",
    "InvalidPathSetError",
    "NoCurrentPathRetainedError",
    "PathBindError",
    "normalize_uds_path",
    "control_request",
    "cli_main",
]
