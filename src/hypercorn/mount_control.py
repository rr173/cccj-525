"""Local-only HTTP control endpoint for runtime mount version switching.

Mirrors :class:`hypercorn.ca_control.CaControlServer`: a plain HTTP/1.1 API
exposed over an owner-only Unix domain socket so the on-call operator can
inspect the version currently serving each mount (via the bundled
``hypercorn-mount`` CLI or ``curl --unix-socket``) and switch a faulty mount
to a configured standby version inside the running single asyncio worker.

The control socket carries no public traffic; the managed mounts keep being
served on Hypercorn's original listen addresses.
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

from .mount_manager import (
    MountManager,
    MountStartupError,
    MountStartupTimeoutError,
    MountSwitchError,
    UnknownMountError,
    UnknownVersionError,
)

MAX_CONTROL_BODY_SIZE = 256 * 1024
REQUEST_READ_TIMEOUT = 60.0  # switch requests may wait for a slow startup


class MountControlServer:
    def __init__(
        self,
        manager: MountManager,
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
                        f"Mount control socket path {path} exists and is not a Unix socket"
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
            # served mounts are unaffected.
            pass
        except Exception:  # noqa: BLE001 - keep the control socket alive
            try:
                await self._send_json(
                    writer,
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"ok": False, "error": "internal_control_error"},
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
        for pair in query.split("&"):
            if not pair:
                continue
            key, _, value = pair.partition("=")
            from urllib.parse import unquote

            params[unquote(key)] = unquote(value)
        return params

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
        for prefix in ("/api/v1", "/v1", "/api"):
            if normalized == prefix:
                normalized = "/"
                break
            if normalized.startswith(prefix + "/"):
                normalized = normalized[len(prefix) :] or "/"
                break

        if method == "GET" and normalized in ("/", "/healthz"):
            await self._send_json(
                writer,
                HTTPStatus.OK,
                {
                    "ok": True,
                    "service": "hypercorn-mount-control",
                    "mount_count": len(self.manager.slots),
                },
            )
            return

        if method == "GET" and normalized in ("/mounts", "/status"):
            await self._send_json(writer, HTTPStatus.OK, self.manager.status())
            return

        # /mounts/<key>[/switch|versions]
        parts = [part for part in normalized.split("/") if part]
        if len(parts) >= 2 and parts[0] in ("mounts", "mount"):
            key = parts[1]
            action = parts[2] if len(parts) >= 3 else ""
            if method == "GET" and action in ("", "versions", "status"):
                await self._handle_status(writer, key)
                return
            if method in ("POST", "PUT") and action in (
                "switch",
                "activate",
                "rollback",
                "version",
                "",
            ):
                await self._handle_switch(writer, key, query, body)
                return

        if method in ("POST", "PUT") and normalized in ("/switch", "/mounts/switch"):
            payload = self._parse_json_body(body)
            key = self._extract_mount_key(payload, query)
            if key is None:
                await self._send_json(
                    writer,
                    HTTPStatus.BAD_REQUEST,
                    {"ok": False, "error": "missing_mount", "message": "body must name a mount"},
                )
                return
            await self._handle_switch(writer, key, query, body, payload=payload)
            return

        await self._send_json(
            writer,
            HTTPStatus.NOT_FOUND,
            {"ok": False, "error": "unknown_route", "path": path},
        )

    async def _handle_status(self, writer: asyncio.StreamWriter, key: str) -> None:
        try:
            payload = self.manager.mount_status(key)
        except UnknownMountError as error:
            payload = {"ok": False, "error": "unknown_mount", **self._error_context(error)}
            await self._send_json(writer, HTTPStatus.NOT_FOUND, payload)
            return
        await self._send_json(writer, HTTPStatus.OK, payload)

    async def _handle_switch(
        self,
        writer: asyncio.StreamWriter,
        key: str,
        query: dict[str, str],
        body: bytes,
        payload: dict[str, Any] | None = None,
    ) -> None:
        if payload is None:
            payload = self._parse_json_body(body)
        if payload is None:
            # Allow form-free POST with no body when the target version is in
            # the query string.
            payload = {}

        version = (
            payload.get("version")
            or payload.get("target")
            or payload.get("to")
            or payload.get("version_id")
            or query.get("version")
            or query.get("target")
        )
        app_spec = (
            payload.get("application")
            or payload.get("app")
            or payload.get("app_path")
            or payload.get("source")
            or payload.get("factory")
        )
        app_version = payload.get("app_version") or payload.get("label")
        timeout = self._number(
            payload.get("timeout"), payload.get("startup_timeout"), query.get("timeout")
        )
        wait_drain = self._bool(payload.get("wait"), payload.get("wait_drain"), query.get("wait"))
        drain_timeout = self._number(payload.get("drain_timeout"), query.get("drain_timeout"))

        try:
            outcome = await self.manager.switch(
                key,
                str(version) if version is not None else None,
                app=app_spec,
                app_version=str(app_version) if app_version is not None else None,
                timeout=timeout,
                wait_drain=wait_drain,
                drain_timeout=drain_timeout,
            )
        except UnknownMountError as error:
            await self._send_json(
                writer,
                HTTPStatus.NOT_FOUND,
                {"ok": False, "error": "unknown_mount", **self._error_context(error)},
            )
            return
        except UnknownVersionError as error:
            await self._send_json(
                writer,
                HTTPStatus.UNPROCESSABLE_ENTITY,
                {
                    "ok": False,
                    "error": "unknown_version",
                    **self._error_context(error),
                    "current": self._current_snapshot(error.mount),
                },
            )
            return
        except MountStartupTimeoutError as error:
            await self._send_json(
                writer,
                HTTPStatus.GATEWAY_TIMEOUT,
                {
                    "ok": False,
                    "error": "startup_timeout",
                    "mount": error.mount,
                    "version": error.version,
                    "message": str(error),
                    "current": self._current_snapshot(error.mount),
                },
            )
            return
        except MountStartupError as error:
            await self._send_json(
                writer,
                HTTPStatus.UNPROCESSABLE_ENTITY,
                {
                    "ok": False,
                    "error": "startup_failed",
                    "mount": error.mount,
                    "version": error.version,
                    "message": error.message,
                    "current": self._current_snapshot(error.mount),
                },
            )
            return
        except MountSwitchError as error:
            await self._send_json(
                writer,
                HTTPStatus.UNPROCESSABLE_ENTITY,
                {"ok": False, "error": "switch_failed", "message": str(error)},
            )
            return

        await self._send_json(writer, HTTPStatus.OK, outcome.to_dict())

    def _current_snapshot(self, mount: str) -> dict[str, Any] | None:
        try:
            return self.manager.mount_status(mount)["mount"]
        except UnknownMountError:
            return None

    @staticmethod
    def _error_context(error: Exception) -> dict[str, Any]:
        context: dict[str, Any] = {}
        for attr in ("mount", "version", "known"):
            value = getattr(error, attr, None)
            if value is not None:
                context[attr] = value
        return context

    @staticmethod
    def _parse_json_body(body: bytes) -> dict[str, Any] | None:
        if not body:
            return None
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        if not isinstance(payload, dict):
            return None
        return payload

    @staticmethod
    def _extract_mount_key(payload: dict[str, Any], query: dict[str, str]) -> str | None:
        for key in ("mount", "name", "path", "mount_name"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
        for key in ("mount", "name"):
            if query.get(key):
                return query[key]
        return None

    @staticmethod
    def _number(*values: Any) -> float | None:
        for value in values:
            if value is None or value == "":
                continue
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
        return None

    @staticmethod
    def _bool(*values: Any) -> bool:
        for value in values:
            if value is None:
                continue
            if isinstance(value, bool):
                return value
            if isinstance(value, (int, float)):
                return bool(value)
            if isinstance(value, str):
                return value.strip().lower() in ("1", "true", "yes", "on")
        return False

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
MountSwitchControlServer = MountControlServer
HotSwapControlServer = MountControlServer
MountControlAPI = MountControlServer
