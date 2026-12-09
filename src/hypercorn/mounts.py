"""Public entry point for runtime mount version switching.

This module re-exports the implementation in
:mod:`hypercorn.mount_manager` under the shorter ``hypercorn.mounts`` name.
"""

from __future__ import annotations

from .mount_manager import (
    coerce_mount_spec,
    DEFAULT_SHUTDOWN_TIMEOUT,
    DEFAULT_STARTUP_TIMEOUT,
    extract_mount_manager,
    MountGeneration,
    MountManager,
    MountRegistry,
    MountRouter,
    MountShutdownTimeout,
    MountShutdownTimeoutError,
    MountSlot,
    MountSpec,
    MountStartupError,
    MountStartupTimeout,
    MountStartupTimeoutError,
    MountSwitcher,
    MountSwitchError,
    resolve_app_spec,
    SwitchOutcome,
    UnknownMountError,
    UnknownVersionError,
    VersionedMountManager,
)

__all__ = (
    "DEFAULT_SHUTDOWN_TIMEOUT",
    "DEFAULT_STARTUP_TIMEOUT",
    "MountGeneration",
    "MountManager",
    "MountRegistry",
    "MountRouter",
    "MountShutdownTimeout",
    "MountShutdownTimeoutError",
    "MountSlot",
    "MountSpec",
    "MountStartupError",
    "MountStartupTimeout",
    "MountStartupTimeoutError",
    "MountSwitchError",
    "MountSwitcher",
    "SwitchOutcome",
    "UnknownMountError",
    "UnknownVersionError",
    "VersionedMountManager",
    "coerce_mount_spec",
    "extract_mount_manager",
    "resolve_app_spec",
)
