"""Report and search ASGI applications for the mount-switch operations demo.

These are plain ASGI applications (no web framework required) modelling the
incident:

* ``ReportV2`` is the newly released reports version.  Report *creation* fails
  with 503 (the regression), while report *downloads* still stream slowly and
  complete.
* ``ReportV1`` is the configured last-known-good standby: creation succeeds.
* ``BrokenStartupApp`` is an optional standby candidate whose ASGI startup
  explicitly fails, used to demonstrate the atomic failure path.
* ``SearchApp`` is the unrelated search mount that must keep its original
  application, URLs and state throughout.

Every application builds its own state in its ASGI lifespan startup and every
HTTP request reads the state of the generation that serves it, so old, new
and search requests are visibly isolated by generation.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import Any


def _now() -> float:
    return time.monotonic()


class _VersionedASGIApp:
    mount = "base"
    version = "unknown"

    def __init__(
        self,
        *,
        create_status: int = 201,
        stream_chunk_bytes: int = 16 * 1024,
        stream_chunks: int = 24,
        stream_delay: float = 0.25,
        startup_mode: str = "complete",
    ) -> None:
        self.create_status = create_status
        self.stream_chunk_bytes = stream_chunk_bytes
        self.stream_chunks = stream_chunks
        self.stream_delay = stream_delay
        self.startup_mode = startup_mode

        self.startup_count = 0
        self.shutdown_count = 0
        self.lifecycle_log: list[tuple[str, str, float]] = []
        self.active_downloads = 0

    def _event(self, kind: str) -> None:
        self.lifecycle_log.append((kind, self.version, _now()))
        print(
            f"[apps:{self.mount}:{self.version}] {kind} at {_now():.3f} "
            f"(startups={self.startup_count}, shutdowns={self.shutdown_count})",
            flush=True,
        )

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            await self._lifespan(scope, receive, send)
        else:
            await self._http(scope, receive, send)

    async def _lifespan(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                self.startup_count += 1
                # State established by THIS application's ASGI startup; each
                # generation gets its own fresh state dict.
                scope["state"].update(
                    {
                        "version": self.version,
                        "mount": self.mount,
                        "startup_epoch": uuid.uuid4().hex[:12],
                        "started_monotonic": _now(),
                        "startup_count": self.startup_count,
                        "reports": {},
                    }
                )
                self._event("lifespan.startup")
                if self.startup_mode == "failed":
                    await send(
                        {
                            "type": "lifespan.startup.failed",
                            "message": f"{self.version} configured standby failed its startup check",
                        }
                    )
                    return
                if self.startup_mode == "never":
                    # Simulates a standby that never reports startup complete.
                    await asyncio.Event().wait()
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                self.shutdown_count += 1
                self._event("lifespan.shutdown")
                scope["state"]["shutdown_monotonic"] = _now()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _drain_request(self, receive: Any) -> None:
        while True:
            message = await receive()
            if message.get("type") == "http.disconnect":
                return
            if message.get("type") == "http.request" and not message.get("more_body", False):
                return

    async def _json(self, send: Any, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json; charset=utf-8"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})

    async def _http(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        await self._drain_request(receive)
        path: str = scope["path"]
        state = scope.get("state", {})
        query = scope.get("query_string", b"").decode("ascii", "replace")

        if path == f"/{self.mount}/version":
            await self._json(
                send,
                200,
                {
                    "mount": self.mount,
                    "version": self.version,
                    "state_version": state.get("version"),
                    "startup_epoch": state.get("startup_epoch"),
                    "startup_count": state.get("startup_count"),
                },
            )
            return

        if path == f"/{self.mount}/health":
            await self._json(send, 200, {"ok": True, "mount": self.mount, "version": self.version})
            return

        if self.mount == "reports" and path == "/reports/create":
            if self.create_status >= 400:
                self._event("create_rejected_503")
                await self._json(
                    send,
                    self.create_status,
                    {
                        "error": "report_create_unavailable",
                        "message": "the new reports release cannot create reports",
                        "version": self.version,
                    },
                )
                return
            report_id = int(time.time()) % 1_000_000
            state.setdefault("reports", {})[str(report_id)] = {"created_by": self.version}
            self._event(f"create_ok id={report_id}")
            await self._json(
                send,
                201,
                {"created": True, "report_id": report_id, "version": self.version},
            )
            return

        if self.mount == "reports" and path.startswith("/reports/download/"):
            report_id = path.rsplit("/", 1)[-1] or "latest"
            await self._download(send, report_id, query)
            return

        if self.mount == "search" and path == "/search/query":
            q = ""
            for part in query.split("&"):
                if part.startswith("q="):
                    q = part[2:]
            await self._json(
                send,
                200,
                {
                    "mount": "search",
                    "version": self.version,
                    "state_epoch": state.get("startup_epoch"),
                    "query": q,
                    "results": [
                        {"id": 1, "title": f"report matching {q!r} (served by {self.version})"},
                        {"id": 2, "title": f"another result for {q!r}"},
                    ],
                },
            )
            return

        await self._json(
            send,
            404,
            {"error": "not_found", "mount": self.mount, "version": self.version, "path": path},
        )

    async def _download(self, send: Any, report_id: str, query: str) -> None:
        self.active_downloads += 1
        started = _now()
        self._event(f"download_start id={report_id} active={self.active_downloads}")
        try:
            disposition = f'attachment; filename="report-{report_id}.bin"'
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [
                        (b"content-type", b"application/octet-stream"),
                        (b"x-report-version", self.version.encode("ascii")),
                        (b"content-disposition", disposition.encode()),
                    ],
                }
            )
            payload_chunk = (
                f"{self.mount}:{self.version}:report={report_id}:".encode()
                + b"x" * max(1, self.stream_chunk_bytes - 40)
            )
            for index in range(self.stream_chunks):
                await send(
                    {
                        "type": "http.response.body",
                        "body": payload_chunk,
                        "more_body": True,
                    }
                )
                if self.stream_delay:
                    await asyncio.sleep(self.stream_delay)
            tail = f"\nDOWNLOAD-COMPLETE report={report_id} served_by={self.version}\n".encode()
            await send({"type": "http.response.body", "body": tail, "more_body": False})
            self._event(f"download_finished id={report_id} " f"elapsed={_now() - started:.2f}s")
        finally:
            self.active_downloads -= 1


class ReportV2(_VersionedASGIApp):
    """Faulty new reports release: creation returns 503, downloads work."""

    mount = "reports"
    version = "v2-new"

    def __init__(self, **kwargs: Any) -> None:
        kwargs.setdefault("create_status", 503)
        super().__init__(**kwargs)


class ReportV1(_VersionedASGIApp):
    """Configured standby / last-known-good reports release."""

    mount = "reports"
    version = "v1-stable"

    def __init__(self, **kwargs: Any) -> None:
        kwargs.setdefault("create_status", 201)
        kwargs.setdefault("stream_delay", 0.1)
        kwargs.setdefault("stream_chunks", 12)
        super().__init__(**kwargs)


class BrokenStandbyApp(_VersionedASGIApp):
    """A standby candidate that explicitly fails ASGI startup."""

    mount = "reports"
    version = "v3-broken-startup"

    def __init__(self) -> None:
        super().__init__(create_status=201, startup_mode="failed")


class SlowStartupApp(_VersionedASGIApp):
    """A standby candidate that never reports startup complete."""

    mount = "reports"
    version = "v4-slow-startup"

    def __init__(self) -> None:
        super().__init__(startup_mode="never")


class SearchApp(_VersionedASGIApp):
    """The search mount, unchanged throughout the reports switch."""

    mount = "search"
    version = "search-v1"

    def __init__(self) -> None:
        super().__init__(create_status=200)
