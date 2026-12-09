"""Runtime management of the complete Unix-domain-socket listen path set.

This is the Unix-socket analogue of :mod:`hypercorn.mount_manager`: the listen
*paths* of a single asyncio Hypercorn worker can be replaced while the original
process keeps serving.  The operator submits the **complete target set** in one
operation (through :mod:`hypercorn.path_control` / ``hypercorn-path``) and the
manager returns the result together with the set that is actually effective.

Semantics enforced here
-----------------------

* Every operation keeps at least one path that is currently live (the shared
  path of the migration).  A target that replaces the whole set is rejected
  without touching anything.
* Every *new* path is first created with ``bind(2)`` + ``listen(2)`` on a raw
  socket and only registered with the asyncio loop at commit time.  A candidate
  that is already occupied by another process (``EADDRINUSE``), or that cannot
  listen, fails the whole operation: every candidate created by the attempt is
  closed and its pathname removed, so originally free paths become bindable
  again; pre-existing occupants are never unlinked and keep serving.
* Candidate sockets are never accepted by the event loop before commit, so
  requests arriving on candidate paths during a failed attempt can never enter
  the application.
* Commit adds the new asyncio servers and then closes the listening sockets of
  paths leaving the set and unlinks their pathnames immediately.  Closing an
  ``asyncio.Server`` only stops accepting new connections; connections already
  accepted (e.g. a large download entering through a removed path) keep running
  to completion on their own Hypercorn connection tasks.
* The pathnames of removed listeners are unlinked synchronously right after
  ``Server.close()`` (there is no await between the two), so another process can
  bind the same path immediately.  The old established connections are bound
  to the previous socket inode and are unaffected by the takeover.
"""

from __future__ import annotations

import asyncio
import errno
import inspect
import os
import re
import socket
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

#: Linux ``struct sockaddr_un.sun_path`` is 108 bytes including the NUL.
UDS_PATH_MAX_BYTES = 108
#: Maximum usable path length (the terminating NUL needs one byte).
UDS_PATH_MAX_LEN = UDS_PATH_MAX_BYTES - 1

_SPLIT_RE = re.compile(r"[\s,]+")

#: Stable reason codes for bind/listen failures.
REASON_ADDRESS_IN_USE = "address_in_use"
REASON_PERMISSION_DENIED = "permission_denied"
REASON_PARENT_MISSING = "parent_directory_missing"
REASON_PATH_TOO_LONG = "path_too_long"
REASON_NOT_A_DIRECTORY = "not_a_directory"
REASON_SYMLINK_LOOP = "symlink_loop"
REASON_BIND_FAILED = "bind_failed"
REASON_LISTEN_FAILED = "listen_failed"


class PathSetError(Exception):
    """Base class for path-set reconfiguration failures."""

    #: HTTP status used by the control layer unless overridden.
    status_code = 422
    code = "path_set_error"

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code
        if status is not None:
            self.status_code = status
        self.details: dict[str, Any] = details or {}


class InvalidPathSetError(PathSetError):
    """The submitted target set is malformed or empty."""

    status_code = 400
    code = "invalid_path_set"


class NoCurrentPathRetainedError(PathSetError):
    """The target set does not contain any currently active path."""

    status_code = 422
    code = "no_current_path_retained"


class PathBindError(PathSetError):
    """One or more candidate paths could not be bound/listened."""

    status_code = 409
    code = "path_bind_failed"

    def __init__(
        self,
        failures: list[dict[str, Any]],
        *,
        requested: list[str],
        effective: list[str],
        message: str | None = None,
    ) -> None:
        self.failures = failures
        self.requested = requested
        self.effective = effective
        details = {
            "failures": failures,
            "requested": requested,
            "effective": effective,
            "effective_paths": effective,
            "rollback": (
                "candidate sockets created by this attempt were closed and "
                "their pathnames removed; the previous set remains active"
            ),
        }
        super().__init__(
            message or "one or more target Unix socket paths could not be established",
            code=self.code,
            status=self.status_code,
            details=details,
        )


def normalize_uds_path(spec: str | os.PathLike[str]) -> str:
    """Normalize a UDS listen specification to a canonical absolute path.

    Accepts a bare filesystem path (``/run/foo.sock`` or ``relative.sock``)
    and the Hypercorn spellings ``unix:/path`` and ``unix:///path``.
    """
    if isinstance(spec, os.PathLike):
        spec = os.fspath(spec)
    if not isinstance(spec, str):
        raise InvalidPathSetError(f"Unix socket path must be a string, got {type(spec).__name__}")

    value = spec.strip()
    if not value:
        raise InvalidPathSetError("Unix socket path is empty")

    if value.startswith("unix://"):
        value = value[len("unix://") :]
    elif value.startswith("unix:"):
        value = value[len("unix:") :]

    value = os.path.expanduser(value)
    value = os.path.normpath(value)
    # Linux treats repeated leading slashes as a single slash for UDS paths;
    # collapse them so identity comparisons and unlink() hit one canonical name.
    while value.startswith("//"):
        value = "/" + value.lstrip("/")

    if not value.startswith("/"):
        # Relative paths are resolved against the worker process cwd, exactly as
        # the kernel resolves bind(2) at startup.
        value = os.path.abspath(value)

    encoded = value.encode("utf-8", "surrogateescape")
    if len(encoded) > UDS_PATH_MAX_LEN:
        raise InvalidPathSetError(
            f"Unix socket path {value!r} is {len(encoded)} bytes; Linux limits "
            f"sun_path to {UDS_PATH_MAX_LEN} usable bytes",
            code="path_too_long",
            status=400,
        )
    return value


def _reason_for_oserror(error: OSError) -> str:
    if error.errno == errno.EADDRINUSE:
        return REASON_ADDRESS_IN_USE
    if error.errno == errno.EACCES:
        return REASON_PERMISSION_DENIED
    if error.errno == errno.ENOENT:
        return REASON_PARENT_MISSING
    if error.errno in (errno.ENAMETOOLONG, errno.EINVAL):
        return REASON_PATH_TOO_LONG
    if error.errno == errno.ENOTDIR:
        return REASON_NOT_A_DIRECTORY
    if error.errno == errno.ELOOP:
        return REASON_SYMLINK_LOOP
    return REASON_BIND_FAILED


@dataclass
class PathListener:
    """One committed UDS listen path and its asyncio server."""

    path: str
    raw_sock: socket.socket
    server: asyncio.AbstractServer | None = None
    initial: bool = False
    connections: int = 0
    created_monotonic: float = field(default_factory=time.monotonic)
    closed: bool = False


ServerCallback = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


class PathSetManager:
    """Owns the effective UDS listen-path set inside one asyncio worker.

    The manager is driven by the local control API (or directly by tests).  It
    never restarts the process and never touches the ASGI application: every
    listener serves the same Hypercorn callback passed at construction.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        server_callback: ServerCallback,
        *,
        backlog: int = 100,
        log: Any | None = None,
    ) -> None:
        self.loop = loop
        self._server_callback = server_callback
        self.backlog = int(backlog or 100)
        self.log = log

        # Insertion order is the effective order; after a successful apply the
        # dict is rebuilt in submitted target order.
        self._listeners: dict[str, PathListener] = {}
        self._lock = asyncio.Lock()
        self._operation_seq = 0
        self._last_operation: dict[str, Any] | None = None
        self._closed = False
        #: Stable identity of this process/manager, useful for verifiers that
        #: need to prove a new path is served by the *same* Hypercorn process.
        self.boot_id = uuid.uuid4().hex[:16]

    # ------------------------------------------------------------------ #
    # Input normalization
    # ------------------------------------------------------------------ #

    @staticmethod
    def normalize_target(paths: Any) -> list[str]:
        """Normalize any accepted target representation into ordered unique paths."""
        if paths is None:
            return []

        if isinstance(paths, (str, os.PathLike)):
            items: list[Any] = [paths]
        elif isinstance(paths, (list, tuple)):
            items = list(paths)
        else:
            raise InvalidPathSetError(
                "target paths must be a list of Unix socket path strings",
                code="invalid_paths_type",
                status=400,
            )

        target: list[str] = []
        for item in items:
            if isinstance(item, dict):
                item = item.get("path") or item.get("socket") or item.get("address")
                item = item or item.get("bind") or item.get("name")
            if isinstance(item, (list, tuple)):
                for sub in item:
                    PathSetManager._append_normalized(target, sub)
                continue
            if item is None:
                continue
            for piece in _SPLIT_RE.split(str(item)):
                if piece:
                    PathSetManager._append_normalized(target, piece)
        return target

    @staticmethod
    def _append_normalized(target: list[str], raw: Any) -> None:
        path = normalize_uds_path(raw)
        if path not in target:
            target.append(path)

    # ------------------------------------------------------------------ #
    # Lifecycle / inspection
    # ------------------------------------------------------------------ #

    @property
    def effective_paths(self) -> list[str]:
        return list(self._listeners.keys())

    def status(self) -> dict[str, Any]:
        paths = [
            {
                "path": listener.path,
                "state": "closed" if listener.closed else "active",
                "connections": listener.connections,
                "initial": listener.initial,
            }
            for listener in list(self._listeners.values())
        ]
        effective = [item["path"] for item in paths if item["state"] == "active"]
        return {
            "ok": True,
            "service": "hypercorn-path-control",
            "manager": "PathSetManager",
            "boot_id": self.boot_id,
            "count": len(effective),
            "effective_paths": effective,
            "current_paths": effective,
            "paths": paths,
            "operation_count": self._operation_seq,
            "last_operation": self._last_operation,
        }

    async def adopt_socket(self, sock: socket.socket, *, initial: bool = True) -> PathListener:
        """Register a Hypercorn-created UDS socket as an initial managed path."""
        name = sock.getsockname()
        if isinstance(name, bytes):
            name = os.fsdecode(name)
        path = normalize_uds_path(name)
        if path in self._listeners:
            raise RuntimeError(f"path manager already owns listener for {path!r}")

        listener = PathListener(path=path, raw_sock=sock, initial=initial)
        server = await asyncio.start_server(
            self._make_connection_callback(path),
            backlog=self.backlog,
            sock=sock,
        )
        listener.server = server
        self._listeners[path] = listener
        await self._log(f"PathSetManager adopted initial UDS listener unix:{path}")
        return listener

    async def aclose(self) -> None:
        """Stop all managed listeners at process shutdown.

        Only the listening sockets are closed; established connections belong to
        Hypercorn's per-connection tasks and are drained by ``worker_serve``'s
        graceful shutdown gather.  Pathnames are removed so a restart starts
        from a clean state (Hypercorn's own socket creation also unlinks stale
        socket files).
        """
        self._closed = True
        for listener in list(self._listeners.values()):
            listener.closed = True
            if listener.server is not None:
                try:
                    listener.server.close()
                except Exception:  # noqa: BLE001 - shutdown cleanup must not raise
                    pass
            try:
                os.unlink(listener.path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
        self._listeners.clear()

    # ------------------------------------------------------------------ #
    # Connection accounting wrapper
    # ------------------------------------------------------------------ #

    def _make_connection_callback(self, path: str) -> ServerCallback:
        async def connection_callback(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            listener = self._listeners.get(path)
            if listener is not None:
                listener.connections += 1
            try:
                # This is Hypercorn's _server_callback: it registers the
                # connection task in worker_serve's server_tasks set and runs
                # the full HTTP protocol stack.
                await self._server_callback(reader, writer)
            finally:
                listener = self._listeners.get(path)
                if listener is not None:
                    listener.connections = max(0, listener.connections - 1)

        return connection_callback

    # ------------------------------------------------------------------ #
    # The atomic reconfiguration operation
    # ------------------------------------------------------------------ #

    async def apply_target(self, paths: Any, *, source: str = "control-api") -> dict[str, Any]:
        """Atomically replace the effective set with the complete ``paths`` set.

        Returns the operation result (including ``effective``) on success and
        raises :class:`PathSetError` subclasses on any explicit failure.  The
        previous set keeps serving on every failure path.
        """
        target = self.normalize_target(paths)
        if not target:
            raise InvalidPathSetError(
                "the target listen-path set must contain at least one path",
                code="empty_path_set",
                status=400,
            )

        async with self._lock:
            if self._closed:
                raise PathSetError("path set manager is closed", code="manager_closed", status=503)

            old_listeners = dict(self._listeners)
            current = list(old_listeners.keys())
            target_set = set(target)
            current_set = set(current)

            retained = [path for path in target if path in current_set]
            added = [path for path in target if path not in current_set]
            removed = [path for path in current if path not in target_set]

            if not retained:
                raise NoCurrentPathRetainedError(
                    "refusing to replace the entire listen set: every operation "
                    "must retain at least one currently active path (the shared "
                    "migration path)",
                    details={
                        "requested": target,
                        "effective": current,
                        "effective_paths": current,
                        "retained": [],
                    },
                )

            started = time.monotonic()

            # ---- Phase 1: prepare every new path (bind + listen) ---------- #
            # All syscalls happen synchronously in this loop step, so no request
            # can be accepted on a candidate before the whole set is ready.
            prepared: list[PathListener] = []
            failures: list[dict[str, Any]] = []
            for path in added:
                raw = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                try:
                    # Deliberately do NOT set SO_REUSEADDR and do NOT unlink an
                    # existing path: an occupied candidate must fail with
                    # EADDRINUSE and the occupying service must stay untouched.
                    raw.bind(path)
                    raw.listen(self.backlog)
                    raw.setblocking(False)
                    try:
                        raw.set_inheritable(True)
                    except AttributeError:  # pragma: no cover - POSIX only
                        pass
                except OSError as error:
                    failures.append(
                        {
                            "path": path,
                            "errno": error.errno,
                            "reason": _reason_for_oserror(error),
                            "message": error.strerror or str(error),
                        }
                    )
                    try:
                        raw.close()
                    except OSError:
                        pass
                    continue
                prepared.append(PathListener(path=path, raw_sock=raw))

            if failures:
                # Whole operation fails: release every candidate this attempt
                # created.  Previously active listeners are never touched.
                for listener in prepared:
                    self._discard_candidate(listener)
                await self._log(
                    "Path set apply failed during bind/listen: "
                    + ", ".join(f"{f['path']}({f['reason']})" for f in failures)
                )
                raise PathBindError(failures, requested=target, effective=current)

            # ---- Phase 2: register prepared sockets with the event loop ---- #
            registered: list[PathListener] = []
            try:
                for listener in prepared:
                    server = await asyncio.start_server(
                        self._make_connection_callback(listener.path),
                        backlog=self.backlog,
                        sock=listener.raw_sock,
                    )
                    listener.server = server
                    registered.append(listener)
            except BaseException as error:  # noqa: BLE001 - rollback then report
                for listener in registered:
                    if listener.server is not None:
                        try:
                            listener.server.close()
                        except Exception:  # noqa: BLE001
                            pass
                for listener in prepared:
                    self._discard_candidate(listener)
                if isinstance(error, PathSetError):
                    raise
                raise PathSetError(
                    f"failed to register a new UDS listener with the event loop: {error}",
                    code="listener_registration_failed",
                    status=500,
                    details={
                        "requested": target,
                        "effective": current,
                        "effective_paths": current,
                        "failures": [
                            {
                                "path": listener.path,
                                "reason": REASON_LISTEN_FAILED,
                                "message": str(error),
                            }
                            for listener in prepared
                        ],
                    },
                ) from error

            # ---- Phase 3: commit (publish new set, retire removed paths) --- #
            committed = dict(old_listeners)
            for listener in prepared:
                committed[listener.path] = listener
            # Rebuild in the exact submitted target order so status/effective
            # mirror the operator's complete target collection.
            self._listeners = {path: committed[path] for path in target}

            warnings: list[str] = []
            for path in removed:
                listener = old_listeners.pop(path, None)
                if listener is None:
                    continue
                listener.closed = True
                if listener.server is not None:
                    # close() stops accepting and closes the listening fd but
                    # leaves already-established connections (downloads etc.)
                    # running.  Do NOT await wait_closed(): that would wait for
                    # every in-flight connection and delay the commit result.
                    listener.server.close()
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
                except OSError as error:  # pragma: no cover - environment dependent
                    warnings.append(
                        f"could not remove retired path {path!r}: {error.strerror or error}"
                    )

            self._operation_seq += 1
            outcome: dict[str, Any] = {
                "ok": True,
                "error": None,
                "operation_id": self._operation_seq,
                "action": "apply",
                "source": source,
                "requested": target,
                "effective": target,
                "effective_paths": target,
                "current_paths": target,
                "retained": retained,
                "added": added,
                "removed": removed,
                "changed": bool(added or removed),
                "duration_ms": round((time.monotonic() - started) * 1000, 3),
                "committed_at": time.time(),
                "boot_id": self.boot_id,
                "warnings": warnings,
            }
            self._last_operation = outcome
            await self._log(
                f"Path set apply #{self._operation_seq} committed: "
                f"added={added} removed={removed} retained={retained} "
                f"effective={target}"
            )
            return outcome

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #

    @staticmethod
    def _discard_candidate(listener: PathListener) -> None:
        """Close a prepared candidate and remove the pathname we created."""
        if listener.server is not None:
            try:
                listener.server.close()
            except Exception:  # noqa: BLE001
                pass
        try:
            listener.raw_sock.close()
        except OSError:
            pass
        try:
            os.unlink(listener.path)
        except FileNotFoundError:
            pass
        except OSError:
            # The path may still be held by the kernel; the fd close above is
            # the important part for our socket, and leaving the name would be
            # unusual (same user owns the parent directory).
            pass

    async def _log(self, message: str) -> None:
        if self.log is None:
            return
        try:
            result = self.log.info(f"[path-manager] {message}")
            if inspect.isawaitable(result):
                await result
        except Exception:  # noqa: BLE001 - logging must never break reconfig
            pass


# Descriptive aliases for callers/tests using alternative feature names.
PathManager = PathSetManager
UDSPathManager = PathSetManager
PathListenerManager = PathSetManager
ListenerSetManager = PathSetManager
PathSwitchManager = PathSetManager
PathSetSwitcher = PathSetManager
UnixPathSetManager = PathSetManager
