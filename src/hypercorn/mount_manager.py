"""Runtime version switching for ASGI mounts in a single asyncio worker.

``MountManager`` is a stable ASGI application that fronts an ordered set of
path-prefixed mounts (the same matching and ``root_path`` semantics as
:class:`hypercorn.middleware.DispatcherMiddleware`).  Every mount owns one
*active generation*: a versioned ASGI application with its own ASGI lifespan
conversation and therefore its own startup-established ``state``.

Switching a mount to a configured standby version proceeds in three phases:

1. The candidate generation is started and its lifespan startup is driven to
   an explicit ``lifespan.startup.complete`` (or ``lifespan.startup.failed`` /
   timeout).  A candidate that does not report success is never published.
2. The active pointer is swapped atomically.  From that linearization point new
   requests (including new streams on already open HTTP/2 connections) are
   dispatched to the standby.  Requests already dispatched keep a reference to
   the previous generation and run there to completion.
3. The previous generation is drained: its request counter reaches zero only
   after every application call it accepted has returned (the final response
   messages are awaited through Hypercorn's send path), after which it is sent
   exactly one ``lifespan.shutdown``.

The control plane (see :mod:`hypercorn.mount_control` and
:mod:`hypercorn.mount_cli`) drives :meth:`MountManager.switch` over a local
Unix socket, so the swap happens inside the original service process and on
the original listening address.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from .app_wrappers import ASGIWrapper

__all__ = (
    "MountManager",
    "MountSlot",
    "MountGeneration",
    "MountSpec",
    "LifespanSession",
    "MountSwitchError",
    "UnknownMountError",
    "UnknownVersionError",
    "MountStartupError",
    "MountStartupTimeoutError",
    "MountStartupTimeout",
    "MountShutdownTimeoutError",
    "MountShutdownTimeout",
    "SwitchOutcome",
    "coerce_mount_spec",
    "resolve_app_spec",
    "extract_mount_manager",
)

logger = logging.getLogger("hypercorn.mount")

DEFAULT_STARTUP_TIMEOUT = 60.0
DEFAULT_SHUTDOWN_TIMEOUT = 60.0

# A configured version spec can be an ASGI application instance, an async ASGI
# callable, a class to instantiate, a zero-argument factory (sync or async),
# or an import string such as ``"pkg.module:app"``.
AppSpec = Any


class MountSwitchError(Exception):
    """Base class for mount switch failures."""


class UnknownMountError(MountSwitchError):
    def __init__(self, mount: str, known: Sequence[str] = ()) -> None:
        self.mount = mount
        self.known = list(known)
        super().__init__(
            f"Unknown mount {mount!r}; known mounts: {', '.join(self.known) or 'none'}"
        )


class UnknownVersionError(MountSwitchError):
    def __init__(self, mount: str, version: str, known: Sequence[str] = ()) -> None:
        self.mount = mount
        self.version = version
        self.known = list(known)
        super().__init__(
            f"Unknown version {version!r} for mount {mount!r}; "
            f"configured versions: {', '.join(self.known) or 'none'}"
        )


class MountStartupError(MountSwitchError):
    """The candidate application reported startup failure or raised."""

    def __init__(self, mount: str, version: str, message: str) -> None:
        self.mount = mount
        self.version = version
        self.message = message
        super().__init__(f"Startup of {mount!r} version {version!r} failed: {message}")


class MountStartupTimeoutError(MountStartupError):
    """The candidate did not report ``lifespan.startup.complete`` in time."""

    def __init__(self, mount: str, version: str, timeout: float) -> None:
        self.timeout = timeout
        super().__init__(mount, version, f"no lifespan.startup.complete within {timeout:.1f}s")


class MountShutdownTimeoutError(MountSwitchError):
    def __init__(self, label: str, timeout: float) -> None:
        self.label = label
        self.timeout = timeout
        super().__init__(f"Lifespan shutdown of {label!r} did not complete within {timeout:.1f}s")


# Short aliases for callers that use the *Timeout spelling.
MountStartupTimeout = MountStartupTimeoutError
MountShutdownTimeout = MountShutdownTimeoutError


@dataclass
class MountSpec:
    """Ordered configured versions for one mount.

    ``versions`` maps an operator-visible version label (e.g. ``"v1"``,
    ``"v2"``) to an application spec.  ``current`` selects the version started
    when the service boots; it defaults to the first configured version.
    """

    versions: dict[str, AppSpec]
    current: str | None = None

    def active_key(self) -> str:
        if self.current is not None and self.current in self.versions:
            return self.current
        return next(iter(self.versions))


@dataclass
class SwitchOutcome:
    mount: str
    name: str
    previous_version: str | None
    current_version: str
    startup_timeout: float
    wait_drain: bool
    old_shutdown: str = "pending"  # pending | complete | timeout | failed | none
    drained: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": True,
            "mount": self.mount,
            "name": self.name,
            "previous_version": self.previous_version,
            "current_version": self.current_version,
            "version": self.current_version,
            "switched": self.previous_version != self.current_version,
            "wait_drain": self.wait_drain,
            "drained": self.drained,
            "old_shutdown": self.old_shutdown,
        }


def _label_from_spec(key: str, spec: AppSpec) -> str:
    for attr in ("version", "MOUNT_VERSION", "VERSION", "revision"):
        value = getattr(spec, attr, None)
        if isinstance(value, str) and value:
            return value
    return key


def _import_object(spec: str) -> Any:
    import importlib

    if ":" in spec:
        module_name, attr_path = spec.split(":", 1)
    else:
        module_name, _, attr_path = spec.rpartition(".")
        if not module_name:
            raise ValueError(f"Cannot import application spec {spec!r}")
    module = importlib.import_module(module_name)
    obj: Any = module
    for part in attr_path.split("."):
        obj = getattr(obj, part)
    return obj


async def resolve_app_spec(spec: AppSpec) -> Any:
    """Resolve a configured spec to a callable ASGI application."""
    if isinstance(spec, str):
        app = _import_object(spec)
    elif inspect.isclass(spec):
        app = spec()
    elif inspect.iscoroutinefunction(spec):
        # An async def app(scope, receive, send) ASGI function.
        return spec
    elif callable(getattr(spec, "__call__", None)) and inspect.iscoroutinefunction(spec.__call__):
        # An ASGI application instance with an async __call__.
        return spec
    elif callable(spec):
        # Zero-argument factory (sync or async).
        produced = spec()
        if inspect.isawaitable(produced):
            produced = await produced
        app = produced
    else:
        raise TypeError(f"Unsupported application spec of type {type(spec)!r}")

    if isinstance(app, ASGIWrapper):
        # The wrapper expects the five-argument AppWrapper protocol; the
        # MountManager drives raw ASGI apps directly.
        app = app.app
    if not callable(app):
        raise TypeError(f"Resolved application {app!r} is not callable")
    return app


def coerce_mount_spec(value: Any) -> MountSpec:
    """Normalize the many accepted mount configuration shapes."""
    if isinstance(value, MountSpec):
        return value
    if isinstance(value, Mapping):
        if "versions" in value:
            versions = value["versions"]
            if not isinstance(versions, Mapping) or not versions:
                raise ValueError("MountSpec 'versions' must be a non-empty mapping")
            return MountSpec(
                versions=dict(versions),
                current=value.get("current"),
            )
        # Bare {version_label: app_spec} ordered mapping.
        if not value:
            raise ValueError("A mount must configure at least one version")
        return MountSpec(versions=dict(value), current=None)
    # A single application for the mount.
    return MountSpec(versions={"default": value}, current="default")


class LifespanSession:
    """Drives one ASGI lifespan conversation for one generation.

    The lifespan application runs in its own task with its own ``state`` dict.
    Startup success is gated on an explicit ``lifespan.startup.complete``
    message within ``startup_timeout``.  Shutdown is sent at most once.
    """

    def __init__(
        self,
        app: Any,
        *,
        label: str,
        startup_timeout: float,
        shutdown_timeout: float,
        log: Any | None = None,
    ) -> None:
        self.app = app
        self.label = label
        self.startup_timeout = startup_timeout
        self.shutdown_timeout = shutdown_timeout
        self.log = log
        self.state: dict[str, Any] = {}
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._startup_complete = asyncio.Event()
        self._shutdown_complete = asyncio.Event()
        self._startup_reported = False
        self._startup_error: str | None = None
        self._shutdown_error: str | None = None
        self._task: asyncio.Task[None] | None = None
        self.shutdown_sent = False
        self._shutdown_task: asyncio.Task[None] | None = None

    @property
    def task(self) -> asyncio.Task[None] | None:
        return self._task

    async def start(self) -> None:
        scope: dict[str, Any] = {
            "type": "lifespan",
            "asgi": {"spec_version": "2.0", "version": "3.0"},
            "state": self.state,
        }
        self._task = asyncio.create_task(self._run(scope), name=f"mount-lifespan-{self.label}")
        await self._queue.put({"type": "lifespan.startup"})
        try:
            await asyncio.wait_for(self._startup_complete.wait(), timeout=self.startup_timeout)
        except asyncio.TimeoutError as exc:
            await self._abort()
            mount, _, version = self.label.partition("@")
            raise MountStartupTimeoutError(
                mount, version or self.label, self.startup_timeout
            ) from exc
        if self._startup_error is not None or not self._startup_reported:
            await self._abort()
            mount, _, version = self.label.partition("@")
            message = self._startup_error or (
                "application exited without sending lifespan.startup.complete"
            )
            raise MountStartupError(mount, version or self.label, message)

    async def _abort(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001 - cleanup path
                pass
        self._startup_complete.set()
        self._shutdown_complete.set()

    async def _run(self, scope: dict[str, Any]) -> None:
        try:
            await self.app(scope, self._receive, self._send)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - reported via the gates
            detail = f"{type(exc).__name__}: {exc}"
            if not self._startup_complete.is_set():
                self._startup_error = f"lifespan call raised {detail}"
                self._startup_complete.set()
            elif not self._shutdown_complete.is_set():
                self._shutdown_error = f"lifespan call raised {detail}"
                self._shutdown_complete.set()
        finally:
            self._startup_complete.set()
            self._shutdown_complete.set()

    async def _receive(self) -> dict[str, Any]:
        return await self._queue.get()

    async def _send(self, message: dict[str, Any]) -> None:
        message_type = message.get("type")
        if message_type == "lifespan.startup.complete":
            self._startup_reported = True
            self._startup_complete.set()
        elif message_type == "lifespan.startup.failed":
            self._startup_error = str(message.get("message") or "lifespan.startup.failed")
            self._startup_complete.set()
        elif message_type == "lifespan.shutdown.complete":
            self._shutdown_complete.set()
        elif message_type == "lifespan.shutdown.failed":
            self._shutdown_error = str(message.get("message") or "lifespan.shutdown.failed")
            self._shutdown_complete.set()
        else:
            raise RuntimeError(f"Unexpected lifespan message {message_type!r}")

    async def shutdown(self, timeout: float | None = None) -> None:
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.create_task(
                self._do_shutdown(timeout if timeout is not None else self.shutdown_timeout),
                name=f"mount-shutdown-{self.label}",
            )
        await self._shutdown_task

    async def _do_shutdown(self, timeout: float) -> None:
        if self._task is None or self._task.done():
            return
        if not self.shutdown_sent:
            self.shutdown_sent = True
            await self._queue.put({"type": "lifespan.shutdown"})
        try:
            await asyncio.wait_for(self._shutdown_complete.wait(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise MountShutdownTimeoutError(self.label, timeout) from exc
        if self._shutdown_error is not None:
            raise MountSwitchError(
                f"Lifespan shutdown of {self.label!r} failed: {self._shutdown_error}"
            )
        try:
            await asyncio.wait_for(asyncio.shield(self._task), timeout=timeout)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            pass


class MountGeneration:
    """One published version of a mount's application."""

    def __init__(
        self,
        mount_path: str,
        version: str,
        app: Any,
        *,
        startup_timeout: float,
        shutdown_timeout: float,
        log: Any | None = None,
    ) -> None:
        self.mount_path = mount_path
        self.version = version
        self.app = app
        self.session = LifespanSession(
            app,
            label=f"{mount_path}@{version}",
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
            log=log,
        )
        self.state: dict[str, Any] = self.session.state
        self.in_flight = 0
        self.draining = False
        self.closed = False
        self.shutdown_error: str | None = None
        self._idle = asyncio.Event()
        self._idle.set()
        self._shutdown_task: asyncio.Task[None] | None = None

    def begin_request(self) -> None:
        self.in_flight += 1
        self._idle.clear()

    def end_request(self) -> None:
        self.in_flight -= 1
        if self.in_flight <= 0:
            self.in_flight = 0
            self._idle.set()

    async def wait_idle(self, timeout: float | None = None) -> bool:
        if self.in_flight == 0:
            return True
        try:
            await asyncio.wait_for(self._idle.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def shutdown(self, timeout: float | None = None) -> None:
        if self._shutdown_task is None:
            name = f"generation-shutdown-{self.mount_path}-{self.version}"
            self._shutdown_task = asyncio.create_task(self._run_shutdown(timeout), name=name)
        await self._shutdown_task

    async def _run_shutdown(self, timeout: float | None) -> None:
        try:
            await self.session.shutdown(timeout)
        except Exception as exc:  # noqa: BLE001 - recorded for status/reporting
            self.shutdown_error = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            self.closed = True

    def status_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "in_flight": self.in_flight,
            "draining": self.draining,
            "closed": self.closed,
            "shutdown_sent": self.session.shutdown_sent,
            "shutdown_error": self.shutdown_error,
            "state_keys": sorted(self.state.keys()),
        }


class MountSlot:
    def __init__(
        self,
        path: str,
        spec: MountSpec,
        *,
        startup_timeout: float,
        shutdown_timeout: float,
        log: Any | None = None,
    ) -> None:
        self.path = path
        self.name = path.strip("/") or "root"
        self.spec = spec
        self.startup_timeout = startup_timeout
        self.shutdown_timeout = shutdown_timeout
        self.log = log
        self.lock = asyncio.Lock()
        self.current: MountGeneration | None = None
        self.generations: dict[str, MountGeneration] = {}
        self.draining: list[MountGeneration] = []
        self.last_switch: dict[str, Any] | None = None

    def status_dict(self) -> dict[str, Any]:
        current = self.current
        return {
            "mount": self.path,
            "name": self.name,
            "current_version": current.version if current is not None else self.spec.active_key(),
            "active_version": current.version if current is not None else None,
            "state": "active" if current is not None and not current.closed else "starting",
            "versions": list(self.spec.versions.keys()),
            "configured_versions": list(self.spec.versions.keys()),
            "in_flight": current.in_flight if current is not None else 0,
            "startup_state_keys": sorted(current.state.keys()) if current is not None else [],
            "draining": [generation.status_dict() for generation in self.draining],
            "last_switch": self.last_switch,
        }


class MountManager:
    """Stable ASGI application routing each mount to its active generation."""

    def __init__(
        self,
        mounts: Mapping[str, Any] | Sequence[tuple[str, Any]],
        *,
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT,
        drain_timeout: float | None = None,
        log: Any | None = None,
    ) -> None:
        if isinstance(mounts, Mapping):
            items: list[tuple[str, Any]] = list(mounts.items())
        else:
            items = list(mounts)
        if not items:
            raise ValueError("MountManager requires at least one mount")

        self.startup_timeout = float(startup_timeout)
        self.shutdown_timeout = float(shutdown_timeout)
        self.drain_timeout = drain_timeout
        self.log = log
        self.slots: dict[str, MountSlot] = {}
        self._order: list[str] = []
        self._drain_tasks: set[asyncio.Task[None]] = set()
        self._root_lifespan_started = False
        self._closed = False

        for raw_path, spec_value in items:
            path = str(raw_path)
            if path != "/" and path.endswith("/"):
                path = path.rstrip("/")
            if not path.startswith("/"):
                path = "/" + path
            if path in self.slots:
                raise ValueError(f"Duplicate mount path {path!r}")
            slot = MountSlot(
                path,
                coerce_mount_spec(spec_value),
                startup_timeout=self.startup_timeout,
                shutdown_timeout=self.shutdown_timeout,
                log=log,
            )
            self.slots[path] = slot
            self._order.append(path)

    # ------------------------------------------------------------------ config

    def set_logger(self, log: Any) -> None:
        self.log = log
        for slot in self.slots.values():
            slot.log = log

    def register_version(self, mount: str, version: str, spec: AppSpec) -> None:
        """Add (or replace) a configured version for a mount."""
        slot = self._slot_by_key(mount)
        slot.spec.versions[version] = spec

    def register_mount(self, path: str, spec: Any, *, current: str | None = None) -> MountSlot:
        """Register a new mount (used by programmatic service construction)."""
        normalized = "/" + str(path).strip("/")
        if normalized in self.slots:
            raise ValueError(f"Duplicate mount path {normalized!r}")
        mount_spec = coerce_mount_spec(spec)
        if current is not None:
            mount_spec.current = current
        slot = MountSlot(
            normalized,
            mount_spec,
            startup_timeout=self.startup_timeout,
            shutdown_timeout=self.shutdown_timeout,
            log=self.log,
        )
        self.slots[normalized] = slot
        self._order.append(normalized)
        return slot

    # ------------------------------------------------------------------ lookup

    def _slot_by_key(self, key: str) -> MountSlot:
        if key in self.slots:
            return self.slots[key]
        normalized = key if key.startswith("/") else "/" + key
        if normalized in self.slots:
            return self.slots[normalized]
        stripped = key.strip("/")
        for slot in self.slots.values():
            if slot.name == stripped:
                return slot
        raise UnknownMountError(key, self._order)

    def _select_slot(self, path: str) -> MountSlot | None:
        # Insertion order is significant (longest/most-specific first is the
        # caller's responsibility, exactly like DispatcherMiddleware).
        for mount_path in self._order:
            if path.startswith(mount_path):
                return self.slots[mount_path]
        return None

    # ------------------------------------------------------------------ ASGI

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
        sync_spawn: Any = None,
        call_soon: Any = None,
    ) -> None:
        if scope.get("type") == "lifespan":
            await self._handle_lifespan(scope, receive, send)
        else:
            await self._handle_request(scope, receive, send)

    async def _handle_lifespan(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        startup_message = await receive()
        if startup_message.get("type") not in ("lifespan.startup", None):
            # Hypercorn always drives lifespan with lifespan.startup; tolerate
            # direct test harnesses that send something else.
            pass

        for slot in self.slots.values():
            key = slot.spec.active_key()
            spec = slot.spec.versions[key]
            generation = await self._build_generation(slot, key, spec, self.startup_timeout)
            slot.current = generation
            slot.generations[key] = generation
            await self._alog(
                "info",
                "mount %s active at boot with version %s",
                slot.path,
                generation.version,
            )

        self._root_lifespan_started = True
        await send({"type": "lifespan.startup.complete"})

        while True:
            message = await receive()
            if message.get("type") == "lifespan.shutdown":
                await self.aclose()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_request(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        path = str(scope.get("path", "/"))
        slot = self._select_slot(path)
        if slot is None:
            await self._send_simple(send, 404)
            return
        generation = slot.current
        if generation is None or generation.closed:
            await self._send_simple(send, 503)
            return

        local_scope = dict(scope)
        # Preserve DispatcherMiddleware path semantics: the mount prefix is
        # appended to root_path while scope["path"] stays the full path.
        local_scope["root_path"] = str(scope.get("root_path", "")) + slot.path
        # Each generation's requests observe the state its own lifespan
        # startup established.
        local_scope["state"] = generation.state.copy()

        generation.begin_request()
        try:
            await generation.app(local_scope, receive, send)
        finally:
            generation.end_request()

    @staticmethod
    async def _send_simple(send: Callable[[dict[str, Any]], Awaitable[None]], status: int) -> None:
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [(b"content-length", b"0")],
            }
        )
        await send({"type": "http.response.body"})

    # ------------------------------------------------------------------ switch

    async def _build_generation(
        self,
        slot: MountSlot,
        version: str,
        spec: AppSpec,
        timeout: float | None,
    ) -> MountGeneration:
        app = await resolve_app_spec(spec)
        generation = MountGeneration(
            slot.path,
            version,
            app,
            startup_timeout=(self.startup_timeout if timeout is None else float(timeout)),
            shutdown_timeout=self.shutdown_timeout,
            log=self.log,
        )
        await generation.session.start()
        return generation

    async def switch(
        self,
        mount: str,
        version: str | None = None,
        *,
        app: AppSpec | None = None,
        app_version: str | None = None,
        timeout: float | None = None,
        wait_drain: bool = False,
        drain_timeout: float | None = None,
    ) -> SwitchOutcome:
        """Switch ``mount`` to ``version`` (a configured label) or ``app``.

        The candidate lifespan must report startup success before the active
        pointer moves.  Startup failure/timeout raises and leaves the current
        generation serving.  When ``wait_drain`` is true the call additionally
        waits for the previous generation to drain and shut down; by default
        that happens in the background so the switch returns at the
        linearization point.
        """
        slot = self._slot_by_key(mount)
        async with slot.lock:
            previous = slot.current

            if app is not None:
                candidate_spec = app
                candidate_version = app_version or _label_from_spec(app_version or "adhoc", app)
                if app_version is None and candidate_version == "adhoc":
                    candidate_version = f"adhoc-{uuid.uuid4().hex[:8]}"
            else:
                if version is None:
                    raise MountSwitchError("switch requires a version label or an app spec")
                if version not in slot.spec.versions:
                    raise UnknownVersionError(slot.path, version, list(slot.spec.versions))
                candidate_spec = slot.spec.versions[version]
                candidate_version = version

            # Phase 1: bring the standby up.  No traffic reaches it yet.
            candidate = await self._build_generation(
                slot, candidate_version, candidate_spec, timeout
            )

            # Phase 2: atomic publish.  This is the linearization point.
            slot.current = candidate
            slot.generations[candidate_version] = candidate

            old_shutdown_state = "none"
            drained = False
            if previous is not None and previous is not candidate:
                previous.draining = True
                if previous not in slot.draining:
                    slot.draining.append(previous)
                reaper = asyncio.create_task(
                    self._drain_and_shutdown(slot, previous),
                    name=f"mount-drain-{slot.path}-{previous.version}",
                )
                self._drain_tasks.add(reaper)
                reaper.add_done_callback(self._drain_tasks.discard)
                old_shutdown_state = "pending"

                if wait_drain:
                    effective_drain_timeout = (
                        drain_timeout if drain_timeout is not None else self.drain_timeout
                    )
                    drained = await previous.wait_idle(effective_drain_timeout)
                    if drained:
                        # All accepted application calls have ended.  The final
                        # response messages were awaited through Hypercorn's send
                        # path inside those calls, so the old generation may
                        # now receive its single ASGI shutdown.  The background
                        # reaper reaches the same idempotent shutdown.
                        await previous.shutdown(self.shutdown_timeout)
                        old_shutdown_state = (
                            "complete"
                            if previous.closed and previous.shutdown_error is None
                            else "failed" if previous.shutdown_error is not None else "timeout"
                        )
                    else:
                        # Drain deadline elapsed with requests still in flight.
                        # Never shut down early: the reaper keeps waiting and
                        # performs the shutdown once the generation is idle.
                        old_shutdown_state = "draining"
            outcome = SwitchOutcome(
                mount=slot.path,
                name=slot.name,
                previous_version=previous.version if previous is not None else None,
                current_version=candidate.version,
                startup_timeout=(self.startup_timeout if timeout is None else float(timeout)),
                wait_drain=wait_drain,
                old_shutdown=old_shutdown_state,
                drained=drained,
            )
            slot.last_switch = outcome.to_dict()
            await self._alog(
                "info",
                "mount %s switched %s -> %s",
                slot.path,
                outcome.previous_version,
                outcome.current_version,
            )
            return outcome

    # Backwards/intuitive aliases.
    async def switch_version(self, mount: str, version: str, **kwargs: Any) -> SwitchOutcome:
        return await self.switch(mount, version, **kwargs)

    async def switch_to(
        self, mount: str, version: str | None = None, **kwargs: Any
    ) -> SwitchOutcome:
        return await self.switch(mount, version, **kwargs)

    async def activate(
        self, mount: str, version: str | None = None, **kwargs: Any
    ) -> SwitchOutcome:
        return await self.switch(mount, version, **kwargs)

    async def replace(
        self, mount: str, app: AppSpec, *, version: str | None = None, **kwargs: Any
    ) -> SwitchOutcome:
        return await self.switch(mount, app=app, app_version=version, **kwargs)

    async def replace_version(self, mount: str, version: str, **kwargs: Any) -> SwitchOutcome:
        return await self.switch(mount, version, **kwargs)

    def get_status(self) -> dict[str, Any]:
        return self.status()

    async def _drain_and_shutdown(self, slot: MountSlot, generation: MountGeneration) -> None:
        try:
            idle = await generation.wait_idle(self.drain_timeout)
            if not idle:
                await self._alog(
                    "warning",
                    "mount %s generation %s still has %d in-flight request(s) after "
                    "drain timeout; continuing to wait for completion",
                    slot.path,
                    generation.version,
                    generation.in_flight,
                )
                await generation.wait_idle()
            await generation.shutdown()
            await self._alog(
                "info",
                "mount %s old generation %s drained and shut down",
                slot.path,
                generation.version,
            )
        except Exception as exc:  # noqa: BLE001 - the reaper must never die silently
            await self._alog(
                "exception",
                "mount %s generation %s drain/shutdown failed: %r",
                slot.path,
                generation.version,
                exc,
            )
        finally:
            generation.closed = True
            try:
                slot.draining.remove(generation)
            except ValueError:
                pass

    async def wait_for_drained(
        self, mount: str | None = None, timeout: float | None = None
    ) -> bool:
        """Wait for background drain/shutdown of one mount (or all mounts)."""
        slots = [self._slot_by_key(mount)] if mount is not None else list(self.slots.values())

        async def _all_drained() -> None:
            while True:
                if all(
                    not slot.draining or all(generation.closed for generation in slot.draining)
                    for slot in slots
                ):
                    return
                await asyncio.sleep(0.02)

        try:
            await asyncio.wait_for(_all_drained(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    # ------------------------------------------------------------------ status

    def status(self) -> dict[str, Any]:
        return {
            "ok": True,
            "service": "hypercorn-mount-manager",
            "mounts": [slot.status_dict() for slot in self.slots.values()],
        }

    def mount_status(self, mount: str) -> dict[str, Any]:
        return {"ok": True, "mount": self._slot_by_key(mount).status_dict()}

    # ------------------------------------------------------------------ shutdown

    async def aclose(self) -> None:
        """Shut down every generation exactly once (process/lifespan exit)."""
        if self._closed:
            return
        self._closed = True
        generations: list[MountGeneration] = []
        seen_ids: set[int] = set()

        def _add(generation: MountGeneration | None) -> None:
            if generation is not None and id(generation) not in seen_ids:
                seen_ids.add(id(generation))
                generations.append(generation)

        for slot in self.slots.values():
            for generation in slot.generations.values():
                _add(generation)
            for generation in slot.draining:
                _add(generation)
            _add(slot.current)
        # Stop background reapers; their shutdown is driven directly below.
        for task in list(self._drain_tasks):
            task.cancel()
        if self._drain_tasks:
            await asyncio.gather(*self._drain_tasks, return_exceptions=True)
        results = await asyncio.gather(
            *(generation.shutdown() for generation in generations),
            return_exceptions=True,
        )
        for generation, result in zip(generations, results):
            if isinstance(result, Exception):
                await self._alog(
                    "exception",
                    "error shutting down mount %s generation %s: %r",
                    generation.mount_path,
                    generation.version,
                    result,
                )
            generation.closed = True

    async def _alog(self, level: str, message: str, *args: Any) -> None:
        if self.log is not None:
            method = getattr(self.log, level, None)
            if method is not None:
                try:
                    result = method(message, *args)
                    if inspect.isawaitable(result):
                        await result
                    return
                except Exception:  # noqa: BLE001 - logging must not break switching
                    pass
        log_method = getattr(logger, "error" if level == "exception" else level)
        log_method(message, *args, exc_info=(level == "exception"))


def extract_mount_manager(app: Any) -> MountManager | None:
    """Find the :class:`MountManager` behind Hypercorn's application wrapper."""
    seen: set[int] = set()
    current = app
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, MountManager):
            return current
        inner = getattr(current, "app", None)
        if inner is not None and inner is not current:
            current = inner
            continue
        manager = getattr(current, "mount_manager", None)
        if isinstance(manager, MountManager):
            return manager
        break
    return None


# Descriptive aliases used by different integration styles and tests.
MountRouter = MountManager
MountRegistry = MountManager
MountSwitcher = MountManager
VersionedMountManager = MountManager
HotMountDispatcher = MountManager
HotSwapMounts = MountManager
