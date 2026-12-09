from __future__ import annotations

import asyncio
import json
import os
import socket
import stat
from http import HTTPStatus
from pathlib import Path
from typing import Any

from .ca_trust import ClientTrustManager, TrustBundleError

MAX_TRUST_BODY_SIZE = 16 * 1024 * 1024
REQUEST_READ_TIMEOUT = 30.0


class CaControlServer:
    """Local-only HTTP control endpoint exposed over a Unix domain socket.

    The socket is created with owner-only permissions by default. The endpoint
    intentionally speaks plain HTTP so operators can use either the bundled
    ``hypercorn-ca`` CLI or ``curl --unix-socket``.
    """

    def __init__(
        self,
        manager: ClientTrustManager,
        socket_path: str | os.PathLike[str],
        *,
        mode: int = 0o600,
        max_body_size: int = MAX_TRUST_BODY_SIZE,
    ) -> None:
        self.manager = manager
        self.socket_path = Path(socket_path)
        self.mode = mode
        self.max_body_size = max_body_size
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
                        f"CA control socket path {path} exists and is not a Unix socket"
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
                    {"ok": False, "error": "trust_bundle_too_large"},
                )
                return

            body = await reader.readexactly(content_length) if content_length else b""
            path = target.split("?", 1)[0]

            if method == "GET" and path in ("/ca/fingerprints", "/v1/ca/fingerprints"):
                await self._send_json(
                    writer,
                    HTTPStatus.OK,
                    {"ok": True, **self.manager.current.to_status_dict()},
                )
            elif method in ("POST", "PUT") and path in ("/ca/trust", "/v1/ca/trust"):
                await self._replace_trust(writer, body)
            elif method == "GET" and path in ("/", "/healthz"):
                await self._send_json(
                    writer, HTTPStatus.OK, {"ok": True, "service": "hypercorn-ca-control"}
                )
            else:
                await self._send_json(
                    writer,
                    HTTPStatus.NOT_FOUND,
                    {"ok": False, "error": "unknown_route", "path": path},
                )
        except (asyncio.TimeoutError, ConnectionError, OSError, RuntimeError):
            # The peer disconnected or the local control connection failed; the
            # server itself is unaffected.
            pass
        except Exception:
            try:
                await self._send_json(
                    writer,
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"ok": False, "error": "internal_control_error"},
                )
            except Exception:
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except (ConnectionError, OSError, RuntimeError):
                pass

    async def _replace_trust(
        self,
        writer: asyncio.StreamWriter,
        body: bytes,
    ) -> None:
        try:
            version = await self.manager.replace_pem(body)
        except TrustBundleError as error:
            await self._send_json(
                writer,
                HTTPStatus.UNPROCESSABLE_ENTITY,
                {
                    "ok": False,
                    "error": "invalid_trust_bundle",
                    "message": str(error),
                    "current": self.manager.current.to_status_dict(),
                },
            )
            return

        await self.manager.config.log.info(
            "Client CA trust rotated to revision %s with fingerprints %s",
            version.revision,
            ", ".join(version.fingerprints_sha256),
        )
        await self._send_json(
            writer,
            HTTPStatus.OK,
            {"ok": True, **version.to_status_dict()},
        )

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
