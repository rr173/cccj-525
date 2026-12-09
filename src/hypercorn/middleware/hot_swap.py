"""Hot-swappable dispatcher middleware for mounted ASGI applications.

``HotSwapDispatcher`` is the middleware-facing name for
:class:`hypercorn.mount_manager.MountManager`: it keeps the ordered
path-prefix mount semantics of :class:`~hypercorn.middleware.DispatcherMiddleware`
while allowing the active version of any mount to be replaced at runtime
without restarting the worker or closing listening sockets.
"""

from __future__ import annotations

from ..mount_manager import MountManager

__all__ = (
    "HotSwapDispatcher",
    "HotSwapMountMiddleware",
    "VersionedDispatcher",
    "MountDispatcher",
)


class HotSwapDispatcher(MountManager):
    """Alias of :class:`~hypercorn.mount_manager.MountManager`."""


class HotSwapMountMiddleware(MountManager):
    """Middleware-style alias of :class:`~hypercorn.mount_manager.MountManager`."""


class VersionedDispatcher(MountManager):
    """Alias of :class:`~hypercorn.mount_manager.MountManager`."""


# The most direct analogue of ``DispatcherMiddleware``.
MountDispatcher = MountManager
