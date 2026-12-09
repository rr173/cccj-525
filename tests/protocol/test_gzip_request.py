from __future__ import annotations

import asyncio
import contextlib
import gzip
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

import h2.connection
import h2.events
import pytest
import pytest_asyncio

from hypercorn.app_wrappers import ASGIWrapper
from hypercorn.asyncio.run import worker_serve
from hypercorn.config import Config
from hypercorn.gzip_request import GzipRequestError, GzipRequestGate


def gzip_members(payloads: list[bytes]) -> bytes:
    return b"".join(gzip.compress(payload, compresslevel=6) for payload in payloads)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class RecordingGzipApp:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.started = 0

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
            return

        self.started += 1
        digest = hashlib.sha256()
        size = 0
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            body = message.get("body", b"")
            digest.update(body)
            size += len(body)
            if not message.get("more_body", False):
                break

        headers = {
            name.decode("latin1").lower(): value.decode("latin1")
            for name, value in scope["headers"]
        }
        record = {
            "path": scope["path"],
            "size": size,
            "sha256": digest.hexdigest(),
            "encoding": headers.get("content-encoding"),
            "content_length": headers.get("content-length"),
        }
        self.calls.append(record)
        payload = json.dumps(record).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(payload)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": payload})


@dataclass
class H2Response:
    headers: list[tuple[bytes, bytes]] = field(default_factory=list)
    body: bytearray = field(default_factory=bytearray)
    ended: asyncio.Event = field(default_factory=asyncio.Event)
    reset_code: int | None = None


class H2TestClient:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer
        self.connection = h2.connection.H2Connection()
        self.responses: dict[int, H2Response] = {}
        self.read_task = asyncio.create_task(self._read_loop())

    async def start(self) -> None:
        self.connection.initiate_connection()
        await self.flush()

    async def flush(self) -> None:
        data = self.connection.data_to_send()
        if data:
            self.writer.write(data)
            await self.writer.drain()

    def response(self, stream_id: int) -> H2Response:
        if stream_id not in self.responses:
            self.responses[stream_id] = H2Response()
        return self.responses[stream_id]

    async def _read_loop(self) -> None:
        try:
            while True:
                data = await self.reader.read(65536)
                if not data:
                    break
                events = self.connection.receive_data(data)
                for event in events:
                    if isinstance(event, h2.events.ResponseReceived):
                        self.response(event.stream_id).headers = event.headers
                    elif isinstance(event, h2.events.DataReceived):
                        response = self.response(event.stream_id)
                        response.body.extend(event.data)
                        self.connection.acknowledge_received_data(
                            event.flow_controlled_length, event.stream_id
                        )
                    elif isinstance(event, h2.events.StreamEnded):
                        self.response(event.stream_id).ended.set()
                    elif isinstance(event, h2.events.StreamReset):
                        response = self.response(event.stream_id)
                        response.reset_code = event.error_code
                        response.ended.set()
                await self.flush()
        except (ConnectionError, RuntimeError, asyncio.CancelledError):
            pass

    def _request_headers(
        self,
        path: str,
        *,
        method: str = "POST",
        extra: list[tuple[bytes, bytes]] | None = None,
        end_stream: bool = False,
    ) -> tuple[int, list[tuple[bytes, bytes]]]:
        stream_id = self.connection.get_next_available_stream_id()
        headers = [
            (b":method", method.encode("ascii")),
            (b":path", path.encode("ascii")),
            (b":authority", b"127.0.0.1"),
            (b":scheme", b"http"),
        ]
        if extra:
            headers.extend(extra)
        self.response(stream_id)
        self.connection.send_headers(stream_id, headers, end_stream=end_stream)
        return stream_id, headers

    async def send_data(self, stream_id: int, data: bytes, *, end: bool = True) -> None:
        offset = 0
        while offset < len(data):
            window = min(
                self.connection.local_flow_control_window(stream_id),
                self.connection.max_outbound_frame_size,
                len(data) - offset,
            )
            if window <= 0:
                await asyncio.sleep(0.005)
                continue
            chunk = data[offset : offset + window]
            offset += len(chunk)
            self.connection.send_data(stream_id, chunk, end_stream=end and offset == len(data))
            await self.flush()
        if end and not data:
            self.connection.end_stream(stream_id)
            await self.flush()

    async def post_gzip(self, path: str, payload: bytes, *, max_size: int | None = None) -> int:
        extra = [
            (b"content-encoding", b"gzip"),
            (b"content-length", str(len(payload)).encode("ascii")),
        ]
        stream_id, _ = self._request_headers(path, extra=extra)
        await self.flush()
        await self.send_data(stream_id, payload)
        return stream_id

    async def get(self, path: str) -> int:
        stream_id, _ = self._request_headers(path, method="GET", end_stream=True)
        await self.flush()
        return stream_id

    async def wait(self, stream_id: int, timeout: float = 10.0) -> H2Response:
        response = self.response(stream_id)
        await asyncio.wait_for(response.ended.wait(), timeout)
        return response

    def reset(self, stream_id: int) -> None:
        self.connection.reset_stream(stream_id)

    async def aclose(self) -> None:
        with contextlib.suppress(Exception):
            self.connection.close_connection()
            await self.flush()
        self.writer.close()
        with contextlib.suppress(Exception):
            await self.writer.wait_closed()
        self.read_task.cancel()


async def wait_for_port(port: int) -> None:
    for _ in range(100):
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
        except OSError:
            await asyncio.sleep(0.02)
        else:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()
            return
    raise AssertionError("test server did not start")


@pytest_asyncio.fixture(name="gzip_server")
async def gzip_server_fixture() -> Any:
    app = RecordingGzipApp()
    config = Config()
    config.bind = ["127.0.0.1:0"]
    config.accesslog = None
    config.errorlog = "-"
    config.gzip_request_enabled = True
    config.gzip_request_max_size = 256 * 1024

    sockets = config.create_sockets()
    port = sockets.insecure_sockets[0].getsockname()[1]
    shutdown = asyncio.Event()
    server_task = asyncio.create_task(
        worker_serve(
            ASGIWrapper(app),  # type: ignore[arg-type]
            config,
            sockets=sockets,
            shutdown_trigger=shutdown.wait,
        )
    )
    await wait_for_port(port)

    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    client = H2TestClient(reader, writer)
    await client.start()
    await asyncio.sleep(0.05)

    try:
        yield app, config, client
    finally:
        await client.aclose()
        shutdown.set()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(server_task, timeout=10)
        for socket in sockets.insecure_sockets:
            socket.close()


@pytest.mark.parametrize("chunk_size", [1, 2, 3, 7, 64, 4096])
def test_gate_decodes_concatenated_members_across_boundaries(chunk_size: int) -> None:
    payloads = [bytes((index * 37 + value) % 251 for value in range(50_000)) for index in range(3)]
    compressed = gzip_members(payloads)
    gate = GzipRequestGate(1024 * 1024, chunk_size=4096)
    try:
        for offset in range(0, len(compressed), chunk_size):
            gate.feed(compressed[offset : offset + chunk_size])
        size = gate.finish()
        assert size == sum(map(len, payloads))
        assert gate.read(size) == b"".join(payloads)
        assert gate.member_count == 3
    finally:
        gate.close()


@pytest.mark.parametrize(
    ("payload_factory", "status"),
    [
        (lambda: gzip.compress(b"bad checksum" * 100)[:-8] + b"00000000", 400),
        (lambda: gzip.compress(b"truncated" * 1000)[:-20], 400),
        (lambda: gzip.compress(b"trailing") + b"not-gzip", 400),
        (lambda: gzip.compress(b"partial magic") + b"\x1f", 400),
        (lambda: gzip.compress(b"bad magic") + b"\x1fX", 400),
    ],
)
def test_gate_rejects_invalid_gzip(payload_factory: Any, status: int) -> None:
    gate = GzipRequestGate(1024 * 1024)
    payload = payload_factory()
    with pytest.raises(GzipRequestError) as exc_info:
        for offset in range(0, len(payload), 7):
            gate.feed(payload[offset : offset + 7])
        gate.finish()
    assert exc_info.value.status_code == status
    gate.close()


def test_gate_rejects_decompressed_size_over_limit() -> None:
    gate = GzipRequestGate(128)
    try:
        with pytest.raises(GzipRequestError) as exc_info:
            gate.feed(gzip.compress(bytes(range(256)) * 20, compresslevel=1))
        assert exc_info.value.status_code == 413
    finally:
        gate.close()


def test_config_gzip_options_and_aliases() -> None:
    config = Config()
    assert config.gzip_request_enabled is False
    assert config.gzip_request_max_size == 128 * 1024 * 1024

    config.gzip_request = True
    assert config.gzip_request_enabled is True
    config.gzip_request_max_body_size = 1024
    assert config.gzip_request_max_size == 1024

    mapped = Config.from_mapping({"gzip_request_max_decompressed_size": 2048})
    assert mapped.gzip_request_max_size == 2048
    assert mapped.gzip_request_enabled is False


def test_cli_gzip_options(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import Mock

    import hypercorn.__main__ as main_module

    run_mock = Mock()
    monkeypatch.setattr(main_module, "run", run_mock)
    main_module.main(
        [
            "--gzip-request",
            "--gzip-request-max-size",
            "4096",
            "app:app",
        ]
    )
    config = run_mock.call_args_list[0][0][0]
    assert config.gzip_request_enabled is True
    assert config.gzip_request_max_size == 4096


@pytest.mark.asyncio
async def test_h2_gzip_request_is_validated_before_app(gzip_server: Any) -> None:
    app, config, client = gzip_server
    original = bytes((index * 131 + 17) % 251 for index in range(200_000))
    compressed = gzip_members([original[:70_000], original[70_000:140_000], original[140_000:]])

    stream_id = await client.post_gzip("/samples", compressed)
    response = await client.wait(stream_id)
    assert dict(response.headers)[b":status"] == b"200"
    record = json.loads(bytes(response.body))

    assert record["size"] == len(original)
    assert record["sha256"] == sha256(original)
    assert record["encoding"] is None
    assert record["content_length"] == str(len(original))
    assert app.calls == [record]
    assert app.started == 1
    assert config.gzip_request_max_size == 256 * 1024


@pytest.mark.parametrize(
    ("path", "payload_factory", "expected_status"),
    [
        ("/bad-checksum", lambda: gzip.compress(b"bad" * 100)[:-8] + b"00000000", 400),
        ("/truncated", lambda: gzip.compress(b"truncated" * 1000)[:-20], 400),
        ("/trailing", lambda: gzip.compress(b"trailing") + b"garbage", 400),
    ],
)
@pytest.mark.asyncio
async def test_h2_invalid_gzip_returns_400_without_app(
    gzip_server: Any, path: str, payload_factory: Any, expected_status: int
) -> None:
    app, _config, client = gzip_server
    payload = payload_factory()
    stream_id = await client.post_gzip(path, payload)
    response = await client.wait(stream_id)
    assert dict(response.headers)[b":status"] == str(expected_status).encode()
    assert app.calls == []


@pytest.mark.asyncio
async def test_h2_over_limit_returns_413_without_app(gzip_server: Any) -> None:
    app, config, client = gzip_server
    config.gzip_request_max_size = 1024
    payload = gzip.compress(bytes(range(256)) * 20, compresslevel=1)
    stream_id = await client.post_gzip("/too-large", payload)
    response = await client.wait(stream_id)
    assert dict(response.headers)[b":status"] == b"413"
    assert app.calls == []


@pytest.mark.asyncio
async def test_h2_connection_serves_other_streams_after_rejection_and_cancel(
    gzip_server: Any,
) -> None:
    app, _config, client = gzip_server

    bad = gzip.compress(b"bad checksum" * 100)
    bad = bad[:-8] + b"00000000"
    rejected = await client.post_gzip("/rejected", bad)
    rejected_response = await client.wait(rejected)
    assert dict(rejected_response.headers)[b":status"] == b"400"

    ordinary = await client.get("/ordinary")
    ordinary_response = await client.wait(ordinary)
    assert dict(ordinary_response.headers)[b":status"] == b"200"

    # Start a large multi-member upload and send only part of it.
    slow_payload = gzip_members([b"slow-sample-" * 50_000, b"second-member-" * 50_000])
    upload_id, _ = client._request_headers(
        "/slow-upload",
        extra=[
            (b"content-encoding", b"gzip"),
            (b"content-length", str(len(slow_payload)).encode("ascii")),
        ],
        end_stream=False,
    )
    await client.flush()
    await client.send_data(upload_id, slow_payload[: len(slow_payload) // 2], end=False)
    await asyncio.sleep(0.05)

    concurrent = await client.get("/concurrent")
    concurrent_response = await client.wait(concurrent, timeout=10)
    assert dict(concurrent_response.headers)[b":status"] == b"200"

    # Cancel the in-flight upload and verify the connection still serves GETs.
    client.reset(upload_id)
    await client.flush()
    await asyncio.sleep(0.1)
    after_cancel = await client.get("/after-cancel")
    after_response = await client.wait(after_cancel, timeout=10)
    assert dict(after_response.headers)[b":status"] == b"200"

    # A later valid upload is still admitted and reaches the app.
    original = b"after-cancellation-valid-body" * 5_000
    valid = gzip.compress(original)
    valid_id = await client.post_gzip("/valid-after-cancel", valid)
    valid_response = await client.wait(valid_id, timeout=10)
    assert dict(valid_response.headers)[b":status"] == b"200"
    record = json.loads(bytes(valid_response.body))
    assert record["sha256"] == sha256(original)
    assert {call["path"] for call in app.calls} == {
        "/ordinary",
        "/concurrent",
        "/after-cancel",
        "/valid-after-cancel",
    }
