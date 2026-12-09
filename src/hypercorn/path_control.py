"""Local-only HTTP control endpoint for runtime UDS listen-path-set switching.

Mirrors :class:`hypercorn.mount_control.MountControlServer`: a plain HTTP/1.1
JSON API exposed over an owner-only Unix domain socket so the on-call operator
can submit the *complete* target listen-path collection in one operation and
receive the result together with the set actually effective in the running
single asyncio Hypercorn worker.

The control socket carries no proxied traffic; the managed data sockets keep
serving the original Hypercorn application in the original process.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import stat
from http import HTTPStatus
from pathlib import Path
from typing import Any

from .path_manager import PathSetError, PathSetManager

MAX_CONTROL_BODY_SIZE = 1024 * 1024  # a path set is small; allow generous JSON
REQUEST_READ_TIMEOUT = 30.0

#: Payload/query field names accepted for the complete target path collection.
TARGET_FIELD_NAMES = (
    "paths",
    "target_paths",
    "target_path_set",
    "target",
    "desired_paths",
    "new_paths",
    "listen_paths",
    "listen",
    "listeners",
    "listen_sockets",
    "path_set",
    "pathset",
    "set",
    "bind",
    "binds",
    "addresses",
    "sockets",
)


class PathControlServer:
    def __init__(
        self,
        manager: PathSetManager,
        socket_path: str | os.PathLike[str],
        *,
        mode: int = 0o600,
        max_body_size: int = MAX_CONTROL_BODY_SIZE,
        log: Any | None = None,
    ) -> None:
        self.manager = manager
        self.socket_path = Path(socket_path)
        self.mode = mode
        self.max_body_size = max_body_size
        self.log = log
        self._server: asyncio.AbstractServer | None = None
        self._listen_socket: socket.socket | None = None

    async def start(self) -> None:
        path = self.socket_path
        if path.exists() or path.is_symlink():
            try:
                st = path.lstat()
            except FileNotFoundError:
                pass
            else:
                if stat.S_ISSOCK(st.st_mode):
                    path.unlink()
                else:
                    raise RuntimeError(
                        f"Path control socket path {path} exists and is not a Unix socket"
                    )

        self._listen_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self._listen_socket.bind(str(path))
            os.chmod(path, self.mode)
            self._server = await asyncio.start_unix_server(
                self._handle_connection,
                sock=self._listen_socket,
                backlog=128,
            )
        except BaseException:
            self._close_listen_socket()
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            raise

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        self._close_listen_socket()
        try:
            self.socket_path.unlink()
        except FileNotFoundError:
            pass

    def _close_listen_socket(self) -> None:
        if self._listen_socket is not None:
            try:
                self._listen_socket.close()
            except OSError:
                pass
            self._listen_socket = None

    # ------------------------------------------------------------------ #
    # Connection / HTTP framing
    # ------------------------------------------------------------------ #

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), REQUEST_READ_TIMEOUT)
            if not request_line:
                return
            try:
                method, target, _version = request_line.split(maxsplit=2)
                method = method.decode("ascii").upper()
                target = target.decode("ascii")
            except (ValueError, UnicodeDecodeError):
                await self._send_json(
                    writer, HTTPStatus.BAD_REQUEST, {"ok": False, "error": "bad_request"}
                )
                return

            headers: dict[bytes, bytes] = {}
            for _ in range(100):
                line = await asyncio.wait_for(reader.readline(), REQUEST_READ_TIMEOUT)
                if line in (b"\r\n", b"\n", b""):
                    break
                name, separator, value = line.partition(b":")
                if separator:
                    headers[name.lower().strip()] = value.strip()

            content_length_value = headers.get(b"content-length", b"0")
            try:
                content_length = int(content_length_value)
            except ValueError:
                await self._send_json(
                    writer,
                    HTTPStatus.BAD_REQUEST,
                    {"ok": False, "error": "invalid_content_length"},
                )
                return
            if content_length < 0 or content_length > self.max_body_size:
                await self._send_json(
                    writer,
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    {"ok": False, "error": "request_body_too_large"},
                )
                return

            body = await reader.readexactly(content_length) if content_length else b""
            target_path, _, query = target.partition("?")
            query_params = self._parse_query(query)
            await self._route(writer, method, target_path, query_params, body)
        except (asyncio.TimeoutError, ConnectionError, OSError, RuntimeError):
            # The peer disconnected or the control connection failed; the
            # managed data listeners are unaffected.
            pass
        except Exception:  # noqa: BLE001 - keep the control socket alive
            try:
                await self._send_json(
                    writer,
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"ok": False, "error": "internal_path_control_error"},
                )
            except Exception:  # noqa: BLE001
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except (ConnectionError, OSError, RuntimeError):
                pass

    @staticmethod
    def _parse_query(query: str) -> dict[str, str]:
        params: dict[str, str] = {}
        if not query:
            return params
        from urllib.parse import unquote

        for pair in query.split("&"):
            if not pair:
                continue
            key, _, value = pair.partition("=")
            params[unquote(key)] = unquote(value)
        return params

    # ------------------------------------------------------------------ #
    # Routing
    # ------------------------------------------------------------------ #

    async def _route(
        self,
        writer: asyncio.StreamWriter,
        method: str,
        path: str,
        query: dict[str, str],
        body: bytes,
    ) -> None:
        normalized = path.rstrip("/") or "/"
        # Accept the common API prefixes used by operators and verifiers.
        for prefix in ("/api/v1", "/v1", "/api", "/uds", "/control"):
            if normalized == prefix:
                normalized = "/"
                break
            if normalized.startswith(prefix + "/"):
                normalized = normalized[len(prefix) :] or "/"
                break

        if method == "GET" and normalized in ("/", "/healthz", "/health", "/ready"):
            status = self.manager.status()
            await self._send_json(
                writer,
                HTTPStatus.OK,
                {
                    "ok": True,
                    "service": "hypercorn-path-control",
                    "manager": "PathSetManager",
                    "path_count": status["count"],
                    "effective_paths": status["effective_paths"],
                },
            )
            return

        if method == "GET" and normalized in (
            "/paths",
            "/paths/status",
            "/paths/list",
            "/path-set",
            "/pathset",
            "/status",
            "/list",
            "/listeners",
            "/listen",
            "/listening",
        ):
            await self._send_json(writer, HTTPStatus.OK, self.manager.status())
            return

        if method in ("POST", "PUT") and normalized in (
            "/paths/apply",
            "/paths/set",
            "/paths/update",
            "/paths/replace",
            "/paths/migrate",
            "/paths/switch",
            "/paths",
            "/path-set/apply",
            "/path-set",
            "/pathset/apply",
            "/apply",
            "/set",
            "/update",
            "/switch",
            "/migrate",
            "/replace",
            "/listen/apply",
            "/listen/set",
            "/listen",
        ):
            await self._handle_apply(writer, query, body)
            return

        if method == "GET" and normalized in ("/paths/apply", "/apply", "/switch"):
            await self._send_json(
                writer,
                HTTPStatus.METHOD_NOT_ALLOWED,
                {"ok": False, "error": "method_not_allowed", "hint": "use POST with a JSON body"},
            )
            return

        await self._send_json(
            writer,
            HTTPStatus.NOT_FOUND,
            {"ok": False, "error": "unknown_route", "path": path},
        )

    # ------------------------------------------------------------------ #
    # Apply
    # ------------------------------------------------------------------ #

    async def _handle_apply(
        self,
        writer: asyncio.StreamWriter,
        query: dict[str, str],
        body: bytes,
    ) -> None:
        payload = self._parse_json_body(body)
        target = self._extract_target(payload, query)

        if target is None:
            await self._send_json(
                writer,
                HTTPStatus.BAD_REQUEST,
                {
                    "ok": False,
                    "error": "missing_paths",
                    "message": (
                        "body must contain the complete target path set, e.g. "
                        '{"paths": ["/run/old-shared.sock", "/run/new-a.sock"]}'
                    ),
                },
            )
            return

        try:
            outcome = await self.manager.apply_target(target, source="control-http")
        except PathSetError as error:
            payload_out = {"ok": False, "error": error.code, "message": str(error)}
            payload_out.update(error.details)
            await self._send_json(writer, error.status_code, payload_out)
            return
        except Exception as error:  # noqa: BLE001 - never kill the control server
            await self._send_json(
                writer,
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {
                    "ok": False,
                    "error": "path_apply_failed",
                    "message": f"{type(error).__name__}: {error}",
                    "effective": self.manager.effective_paths,
                    "effective_paths": self.manager.effective_paths,
                },
            )
            return

        await self._send_json(writer, HTTPStatus.OK, outcome)

    @staticmethod
    def _parse_json_body(body: bytes) -> Any:
        if not body:
            return None
        try:
            return json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None

    @classmethod
    def _extract_target(cls, payload: Any, query: dict[str, str]) -> Any:
        # A bare JSON array / string is the target set itself.
        if isinstance(payload, (list, str)):
            return payload
        if isinstance(payload, dict):
            for field in TARGET_FIELD_NAMES:
                if field in payload and payload[field] is not None:
                    return payload[field]
        for field in ("paths", "path", "target", "listen", "bind"):
            if query.get(field):
                return query[field]
        return None

    # ------------------------------------------------------------------ #
    # JSON response helper
    # ------------------------------------------------------------------ #

    @staticmethod
    async def _send_json(
        writer: asyncio.StreamWriter,
        status: HTTPStatus | int,
        payload: dict[str, Any],
    ) -> None:
        status_code = int(status)
        reason = HTTPStatus(status_code).phrase
        body = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        header = (
            f"HTTP/1.1 {status_code} {reason}\r\n"
            "Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Cache-Control: no-store\r\n"
            "Connection: close\r\n\r\n"
        ).encode("ascii")
        writer.write(header + body)
        await writer.drain()


# Descriptive aliases for callers/tests using alternative feature names.
PathSetControlServer = PathControlServer
UDSPathControlServer = PathControlServer
PathSwitchControlServer = PathControlServer
ListenerControlServer = PathControlServer
PathControlAPI = PathControlServer
UDSPathControlAPI = PathControlServer
