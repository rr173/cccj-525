#!/usr/bin/env python3
"""Demo Hypercorn service for the Unix-domain-socket listen-path migration drill.

The process serves one small HTTP application on a *starting* set of UDS paths
(the "old" listen list: an old primary plus a shared path).  A local Unix
control socket exposes the atomic path-set migration API implemented in
:mod:`hypercorn.path_manager` / :mod:`hypercorn.path_control`, driven by
``ctl.sh`` or ``python -m hypercorn.path_cli``.

The incident reproduced here: the on-call engineer edits the listen list in the
run configuration to the new paths, but the already running process keeps
accepting on the old paths and the new paths cannot connect.  The fix is to
submit the complete target set through the control socket; the switch happens
inside this same Hypercorn process without a restart.

Endpoints:
    GET /ping       -> small JSON health/identity response (pid + boot id)
    GET /stats      -> request/download counters
    GET /download   -> a multi-megabyte streamed download with a tail marker,
                       slow enough to stay in flight across the switch

Environment variables:
    UDS_SWITCH_DIR       directory for the socket files
                         (default /tmp/hypercorn-uds-switch)
    INITIAL_PATHS        colon-separated starting UDS paths
                         (default $UDS_SWITCH_DIR/old-primary.sock:
                                  $UDS_SWITCH_DIR/shared.sock)
    PATH_CONTROL_SOCKET  control UDS path
                         (default $UDS_SWITCH_DIR/control.sock)
    DOWNLOAD_CHUNKS      number of ~64 KiB chunks per download (default 48)
    DOWNLOAD_DELAY       seconds between chunks (default 0.12)
    LOG_LEVEL            Hypercorn log level (default INFO)
    ACCESS_LOG           "-" (default) for stdout, "off" to disable
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

# Allow running directly from a checkout without installing Hypercorn.
_SRC = Path(__file__).resolve().parents[2] / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from hypercorn.app_wrappers import ASGIWrapper  # noqa: E402
from hypercorn.asyncio.run import worker_serve  # noqa: E402
from hypercorn.config import Config  # noqa: E402


class UDSPathServiceApp:
    """Single ASGI app served identically on every managed UDS path."""

    def __init__(self, *, download_chunks: int, download_delay: float) -> None:
        self.boot_id = uuid.uuid4().hex[:16]
        self.pid = os.getpid()
        self.started_at = time.time()
        self.request_count = 0
        self.download_count = 0
        self.download_bytes = 0
        self.download_chunks = max(1, download_chunks)
        self.download_delay = max(0.0, download_delay)

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            await self._lifespan(receive, send)
            return
        await self._http(scope, receive, send)

    async def _lifespan(self, receive: Any, send: Any) -> None:
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _drain_request(self, receive: Any) -> None:
        while True:
            message = await receive()
            if message.get("type") == "http.disconnect":
                return
            if message.get("type") == "http.request" and not message.get("more_body", False):
                return

    async def _send_json(self, send: Any, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json; charset=utf-8"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"cache-control", b"no-store"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})

    async def _http(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        await self._drain_request(receive)
        self.request_count += 1
        path = scope.get("path", "/")
        query = scope.get("query_string", b"").decode("ascii", "replace")

        if path in ("/", "/index"):
            await self._send_json(
                send,
                200,
                {
                    "service": "uds-path-switch-demo",
                    "boot_id": self.boot_id,
                    "pid": self.pid,
                    "endpoints": ["/ping", "/stats", "/download"],
                    "note": "The same application is served on every effective UDS path.",
                },
            )
            return

        if path == "/ping":
            await self._send_json(
                send,
                200,
                {
                    "ok": True,
                    "service": "uds-path-switch-demo",
                    "boot_id": self.boot_id,
                    "pid": self.pid,
                    "request_seq": self.request_count,
                    "path": path,
                    "query": query,
                    "uptime_seconds": round(time.time() - self.started_at, 3),
                },
            )
            return

        if path == "/stats":
            await self._send_json(
                send,
                200,
                {
                    "ok": True,
                    "boot_id": self.boot_id,
                    "pid": self.pid,
                    "requests": self.request_count,
                    "downloads": self.download_count,
                    "download_bytes": self.download_bytes,
                },
            )
            return

        if path == "/download":
            await self._download(send)
            return

        await self._send_json(send, 404, {"ok": False, "error": "not_found", "path": path})

    async def _download(self, send: Any) -> None:
        self.download_count += 1
        download_id = uuid.uuid4().hex[:8]
        chunks: list[bytes] = []
        for index in range(self.download_chunks):
            header = f"UDS-SERVICE-DOWNLOAD chunk={index:04d} id={download_id}\n".encode()
            # ~64 KiB per chunk; the repetitive padding makes the transfer
            # delay-bound rather than CPU-bound.
            chunks.append(header + (b"z" * (64 * 1024 - len(header))))
        tail = (
            f"UDS-SERVICE-DOWNLOAD-TAIL id={download_id} boot={self.boot_id} "
            f"pid={self.pid} chunks={self.download_chunks}\n"
        ).encode()
        chunks.append(tail)
        total = sum(len(chunk) for chunk in chunks)
        self.download_bytes += total

        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"application/octet-stream"),
                    (b"content-length", str(total).encode("ascii")),
                    (b"x-download-id", download_id.encode("ascii")),
                ],
            }
        )

        for index, chunk in enumerate(chunks):
            await send({"type": "http.response.body", "body": chunk, "more_body": True})
            if self.download_delay and index < len(chunks) - 1:
                await asyncio.sleep(self.download_delay)
        await send({"type": "http.response.body", "body": b"", "more_body": False})


def build_config(state_dir: Path, initial_paths: list[str], control_socket: str) -> Config:
    config = Config()
    config.bind = [f"unix:{path}" for path in initial_paths]
    config.errorlog = "-"
    access_log = os.environ.get("ACCESS_LOG", "-").strip().lower()
    config.accesslog = None if access_log in ("off", "none", "null", "") else "-"
    config.loglevel = os.environ.get("LOG_LEVEL", "INFO")
    config.keep_alive_timeout = 10
    config.read_timeout = 60
    config.graceful_timeout = float(os.environ.get("GRACEFUL_TIMEOUT", "60"))
    config.shutdown_timeout = 30
    config.startup_timeout = 30
    config.backlog = 256

    config.path_control_socket = control_socket
    config.path_control_socket_mode = 0o600

    print(
        json.dumps(
            {
                "event": "service-starting",
                "pid": os.getpid(),
                "state_dir": str(state_dir),
                "initial_paths": initial_paths,
                "control_socket": control_socket,
                "download_chunks": int(os.environ.get("DOWNLOAD_CHUNKS", "48")),
                "download_delay": float(os.environ.get("DOWNLOAD_DELAY", "0.12")),
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    return config


async def main() -> None:
    state_dir = Path(os.environ.get("UDS_SWITCH_DIR", "/tmp/hypercorn-uds-switch"))
    state_dir.mkdir(parents=True, exist_ok=True)

    raw_initial = os.environ.get("INITIAL_PATHS", "").strip()
    if raw_initial:
        initial_paths = [part.strip() for part in raw_initial.split(":") if part.strip()]
    else:
        initial_paths = [
            str(state_dir / "old-primary.sock"),
            str(state_dir / "shared.sock"),
        ]
    control_socket = os.environ.get("PATH_CONTROL_SOCKET", str(state_dir / "control.sock"))

    config = build_config(state_dir, initial_paths, control_socket)
    app = UDSPathServiceApp(
        download_chunks=int(os.environ.get("DOWNLOAD_CHUNKS", "48")),
        download_delay=float(os.environ.get("DOWNLOAD_DELAY", "0.12")),
    )
    sockets = config.create_sockets()
    await worker_serve(ASGIWrapper(app), config, sockets=sockets)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
