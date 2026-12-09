from __future__ import annotations

from collections.abc import Awaitable, Callable
from enum import auto, Enum
from time import time
from urllib.parse import unquote

from .events import (
    Body,
    EndBody,
    Event,
    InformationalResponse,
    Request,
    Response,
    StreamClosed,
    Trailers,
)
from ..ca_trust import ClientTrustDenied
from ..config import Config
from ..gzip_request import (
    CHUNK_SIZE as GZIP_REPLAY_CHUNK_SIZE,
    GzipRequestError,
    GzipRequestGate,
    is_gzip_content_encoding,
)
from ..typing import (
    AppWrapper,
    ASGISendEvent,
    HTTPResponseStartEvent,
    HTTPScope,
    TaskGroup,
    WorkerContext,
)
from ..utils import (
    build_and_validate_headers,
    suppress_body,
    UnexpectedMessageError,
    valid_server_name,
)

TRAILERS_VERSIONS = {"2", "3"}
PUSH_VERSIONS = {"2", "3"}
EARLY_HINTS_VERSIONS = {"2", "3"}


class ASGIHTTPState(Enum):
    # The ASGI Spec is clear that a response should not start till the
    # framework has sent at least one body message hence why this
    # state tracking is required.
    REQUEST = auto()
    RESPONSE = auto()
    TRAILERS = auto()
    CLOSED = auto()


class HTTPStream:
    def __init__(
        self,
        app: AppWrapper,
        config: Config,
        context: WorkerContext,
        task_group: TaskGroup,
        ssl: bool,
        client: tuple[str, int] | None,
        server: tuple[str, int] | None,
        send: Callable[[Event], Awaitable[None]],
        stream_id: int,
        peer_certificate: bytes | None = None,
    ) -> None:
        self.app = app
        self.client = client
        self.closed = False
        self.config = config
        self.context = context
        self.response: HTTPResponseStartEvent
        self.scope: HTTPScope
        self.send = send
        self.scheme = "https" if ssl else "http"
        self.server = server
        self.start_time: float
        self.state = ASGIHTTPState.REQUEST
        self.stream_id = stream_id
        self.task_group = task_group
        self.peer_certificate = peer_certificate
        self.app_put: Callable[..., Awaitable[None]] | None = None
        self.gzip_gate: GzipRequestGate | None = None

    @property
    def idle(self) -> bool:
        return False

    async def handle(self, event: Event) -> None:
        if self.closed:
            return
        elif isinstance(event, Request):
            self.start_time = time()
            path, _, query_string = event.raw_path.partition(b"?")
            self.scope = {
                "type": "http",
                "http_version": event.http_version,
                "asgi": {"spec_version": "2.1", "version": "3.0"},
                "method": event.method,
                "scheme": self.scheme,
                "path": unquote(path.decode("ascii")),
                "raw_path": path,
                "query_string": query_string,
                "root_path": self.config.root_path,
                "headers": event.headers,
                "client": self.client,
                "server": self.server,
                "state": event.state.copy(),  # type: ignore[typeddict-item]
                "extensions": {},
            }

            if event.http_version in TRAILERS_VERSIONS:
                self.scope["extensions"]["http.response.trailers"] = {}

            if event.http_version in PUSH_VERSIONS:
                self.scope["extensions"]["http.response.push"] = {}

            if event.http_version in EARLY_HINTS_VERSIONS:
                self.scope["extensions"]["http.response.early_hint"] = {}

            try:
                self._authorize_client_trust()
            except ClientTrustDenied as error:
                await self._send_trust_denied(error)
                self.closed = True
                return

            if not valid_server_name(self.config, event):
                await self._send_error_response(404)
                self.closed = True
            elif self._gzip_request_is_enabled(event.headers):
                self.gzip_gate = GzipRequestGate(self.config.gzip_request_max_size)
            else:
                await self._spawn_application()

        elif isinstance(event, Body):
            if self.gzip_gate is not None:
                try:
                    self.gzip_gate.feed(event.data)
                except GzipRequestError as error:
                    await self._reject_gzip_request(error)
            else:
                await self.app_put(
                    {"type": "http.request", "body": bytes(event.data), "more_body": True}
                )
        elif isinstance(event, EndBody):
            if self.gzip_gate is not None:
                await self._complete_gzip_request()
            else:
                await self.app_put({"type": "http.request", "body": b"", "more_body": False})
        elif isinstance(event, StreamClosed):
            self.closed = True
            if self.gzip_gate is not None:
                self.gzip_gate.close()
                self.gzip_gate = None
            if self.state != ASGIHTTPState.CLOSED:
                await self.config.log.access(self.scope, None, time() - self.start_time)
            if self.app_put is not None:
                await self.app_put({"type": "http.disconnect"})

    async def app_send(self, message: ASGISendEvent | None) -> None:
        if message is None:  # ASGI App has finished sending messages
            if not self.closed:
                # Cleanup if required
                if self.state == ASGIHTTPState.REQUEST:
                    await self._send_error_response(500)
                await self.send(StreamClosed(stream_id=self.stream_id))
        else:
            if message["type"] == "http.response.start" and self.state == ASGIHTTPState.REQUEST:
                self.response = message
                headers = build_and_validate_headers(self.response.get("headers", []))
                await self.send(
                    Response(
                        stream_id=self.stream_id,
                        headers=headers,
                        status_code=int(self.response["status"]),
                    )
                )
                self.state = ASGIHTTPState.RESPONSE
            elif (
                message["type"] == "http.response.push"
                and self.scope["http_version"] in PUSH_VERSIONS
            ):
                if not isinstance(message["path"], str):
                    raise TypeError(f"{message['path']} should be a str")
                headers = [(b":scheme", self.scope["scheme"].encode())]
                for name, value in self.scope["headers"]:
                    if name == b"host":
                        headers.append((b":authority", value))
                headers.extend(build_and_validate_headers(message["headers"]))
                await self.send(
                    Request(
                        stream_id=self.stream_id,
                        headers=headers,
                        http_version=self.scope["http_version"],
                        method="GET",
                        raw_path=message["path"].encode(),
                        state=self.scope["state"],
                    )
                )
            elif (
                message["type"] == "http.response.early_hint"
                and self.scope["http_version"] in EARLY_HINTS_VERSIONS
                and self.state == ASGIHTTPState.REQUEST
            ):
                headers = [(b"link", bytes(link).strip()) for link in message["links"]]
                await self.send(
                    InformationalResponse(
                        stream_id=self.stream_id,
                        headers=headers,
                        status_code=103,
                    )
                )
            elif message["type"] == "http.response.body" and self.state == ASGIHTTPState.RESPONSE:
                if (
                    not suppress_body(self.scope["method"], int(self.response["status"]))
                    and message.get("body", b"") != b""
                ):
                    await self.send(
                        Body(stream_id=self.stream_id, data=bytes(message.get("body", b"")))
                    )

                if not message.get("more_body", False):
                    if self.response.get("trailers", False):
                        self.state = ASGIHTTPState.TRAILERS
                    else:
                        await self._send_closed()
            elif (
                message["type"] == "http.response.trailers"
                and self.scope["http_version"] in TRAILERS_VERSIONS
                and self.state == ASGIHTTPState.REQUEST
            ):
                for name, value in self.scope["headers"]:
                    if name == b"te" and value == b"trailers":
                        headers = build_and_validate_headers(message["headers"])
                        self.response = {
                            "type": "http.response.start",
                            "status": 200,
                            "headers": headers,
                        }
                        await self.send(
                            Response(
                                stream_id=self.stream_id,
                                headers=headers,
                                status_code=200,
                            )
                        )
                        self.state = ASGIHTTPState.TRAILERS
                        break

                if not message.get("more_trailers", False):
                    await self._send_closed()

            elif (
                message["type"] == "http.response.trailers"
                and self.scope["http_version"] in TRAILERS_VERSIONS
                and self.state == ASGIHTTPState.TRAILERS
            ):
                for name, value in self.scope["headers"]:
                    if name == b"te" and value == b"trailers":
                        headers = build_and_validate_headers(message["headers"])
                        await self.send(Trailers(stream_id=self.stream_id, headers=headers))
                        break

                if not message.get("more_trailers", False):
                    await self._send_closed()
            else:
                raise UnexpectedMessageError(self.state, message["type"])

    async def _send_closed(self) -> None:
        await self.send(EndBody(stream_id=self.stream_id))
        self.state = ASGIHTTPState.CLOSED
        await self.config.log.access(self.scope, self.response, time() - self.start_time)
        await self.send(StreamClosed(stream_id=self.stream_id))

    def _gzip_request_is_enabled(self, headers: list[tuple[bytes, bytes]]) -> bool:
        return self.config.gzip_request_enabled and is_gzip_content_encoding(headers)

    async def _spawn_application(self) -> None:
        self.app_put = await self.task_group.spawn_app(
            self.app, self.config, self.scope, self.app_send
        )

    def _rewrite_gzip_headers(self, decompressed_size: int) -> None:
        headers: list[tuple[bytes, bytes]] = []
        content_length_replaced = False
        for name, value in self.scope["headers"]:
            lower_name = name.lower()
            if lower_name == b"content-encoding":
                # The ASGI application receives the decompressed representation.
                continue
            if lower_name == b"content-length":
                if content_length_replaced:
                    continue
                headers.append((b"content-length", str(decompressed_size).encode("ascii")))
                content_length_replaced = True
            else:
                headers.append((name, value))
        self.scope["headers"] = headers

    async def _complete_gzip_request(self) -> None:
        gate = self.gzip_gate
        if gate is None:
            return

        try:
            decompressed_size = gate.finish()
        except GzipRequestError as error:
            await self._reject_gzip_request(error)
            return

        self.gzip_gate = None
        self._rewrite_gzip_headers(decompressed_size)
        app_put = await self.task_group.spawn_app(self.app, self.config, self.scope, self.app_send)
        self.app_put = app_put

        try:
            while True:
                chunk = gate.read(GZIP_REPLAY_CHUNK_SIZE)
                if not chunk:
                    break
                await app_put({"type": "http.request", "body": chunk, "more_body": True})
            await app_put({"type": "http.request", "body": b"", "more_body": False})
        finally:
            gate.close()

    async def _reject_gzip_request(self, error: GzipRequestError) -> None:
        gate = self.gzip_gate
        self.gzip_gate = None
        if gate is not None:
            gate.close()

        if self.state != ASGIHTTPState.REQUEST:
            return

        body = error.detail.encode("utf-8")
        headers = [
            (b"content-type", b"text/plain; charset=utf-8"),
            (b"content-length", str(len(body)).encode("ascii")),
        ]
        await self.send(
            Response(
                stream_id=self.stream_id,
                headers=headers,
                status_code=error.status_code,
            )
        )
        await self.send(Body(stream_id=self.stream_id, data=body))
        await self.send(EndBody(stream_id=self.stream_id))
        self.state = ASGIHTTPState.CLOSED
        await self.config.log.access(
            self.scope,
            {"status": error.status_code, "headers": headers},
            time() - self.start_time,
        )
        await self.send(StreamClosed(stream_id=self.stream_id))

    def _authorize_client_trust(self) -> None:
        manager = getattr(self.config, "client_trust_manager", None)
        if manager is not None:
            manager.authorize_peer_certificate(self.peer_certificate)

    async def _send_trust_denied(self, error: ClientTrustDenied) -> None:
        status_code = 403
        body = f"403 Forbidden: {error}\n".encode("utf-8")
        headers = [
            (b"content-type", b"text/plain; charset=utf-8"),
            (b"content-length", str(len(body)).encode("ascii")),
            (b"connection", b"close"),
            (b"x-hypercorn-client-trust", b"denied"),
        ]
        await self.send(
            Response(
                stream_id=self.stream_id,
                headers=headers,
                status_code=status_code,
            )
        )
        await self.send(Body(stream_id=self.stream_id, data=body))
        await self.send(EndBody(stream_id=self.stream_id))
        self.state = ASGIHTTPState.CLOSED
        await self.config.log.access(
            self.scope,
            {"status": status_code, "headers": headers},
            time() - self.start_time,
        )

    async def _send_error_response(self, status_code: int) -> None:
        await self.send(
            Response(
                stream_id=self.stream_id,
                headers=[(b"content-length", b"0"), (b"connection", b"close")],
                status_code=status_code,
            )
        )
        await self.send(EndBody(stream_id=self.stream_id))
        self.state = ASGIHTTPState.CLOSED
        await self.config.log.access(
            self.scope, {"status": status_code, "headers": []}, time() - self.start_time
        )
