"""Acceptance tests for runtime per-mount version switching.

These tests exercise the exact operator scenario from the incident: a single
asyncio Hypercorn worker serves a reports mount (faulty new version returning
503 on creation, slow downloads still working) and a search mount.  The on-call
operator inspects versions over the local control socket and switches the
reports mount to a configured healthy standby without restarting the process
or changing the listen address.

Covers:
* version inspection via the HTTP control API and the ``hypercorn-mount`` CLI;
* standby startup must explicitly complete; startup failure/timeout fail the
  operation atomically and leave the current version serving;
* successful switch is the linearization point; new streams on a previously
  open HTTP/2 connection reach the standby;
* the search mount and all URL/path semantics are unchanged;
* an in-flight slow download stays on the old generation and completes;
* per-generation ASGI lifespan state is visible to the requests each serves;
* the old generation receives exactly one ``lifespan.shutdown``, after its
  responses and application calls have finished.
"""

from __future__ import annotations

import datetime as dt
import ipaddress
import json
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from hypercorn.app_wrappers import ASGIWrapper
from hypercorn.asyncio.run import worker_serve
from hypercorn.config import Config
from hypercorn.mount_cli import control_request, main as mount_cli_main
from hypercorn.mount_manager import MountManager

# --------------------------------------------------------------------------- #
# Instrumented applications
# --------------------------------------------------------------------------- #


class MountApp:
    """A versioned ASGI application with lifespan/request instrumentation."""

    def __init__(
        self,
        mount: str,
        version: str,
        *,
        create_status: int = 201,
        stream_download: bool = False,
        startup_mode: str = "complete",  # complete | failed | never
        startup_delay: float = 0.0,
    ) -> None:
        self.mount = mount
        self.version = version
        self.create_status = create_status
        self.stream_download = stream_download
        self.startup_mode = startup_mode
        self.startup_delay = startup_delay

        self.startup_count = 0
        self.shutdown_count = 0
        self.events: list[tuple[str, str, float]] = []
        self.client_ports: list[tuple[str, str, int | None]] = []
        self.state_versions: list[str | None] = []

        self.stream_started = asyncio_event()
        self.release_stream = asyncio_event()
        self.active_streams = 0
        self.download_bodies: list[bytes] = []

    def _record(self, kind: str) -> None:
        self.events.append((kind, self.version, time.monotonic()))

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            await self._lifespan(scope, receive, send)
            return
        await self._http(scope, receive, send)

    async def _lifespan(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                self.startup_count += 1
                scope["state"]["version"] = self.version
                scope["state"]["mount"] = self.mount
                scope["state"]["boot"] = self.startup_count
                self._record("startup")
                if self.startup_delay:
                    import asyncio

                    await asyncio.sleep(self.startup_delay)
                if self.startup_mode == "failed":
                    await send(
                        {
                            "type": "lifespan.startup.failed",
                            "message": f"{self.version} intentionally fails startup",
                        }
                    )
                    return
                if self.startup_mode == "never":
                    import asyncio

                    await asyncio.Event().wait()
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                self.shutdown_count += 1
                self._record("shutdown")
                scope["state"]["shutdown"] = True
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _send_json(self, send: Any, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})

    async def _http(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        # Drain the request body (and its terminal event) before responding;
        # this is the well-behaved ASGI pattern and avoids racing the H2
        # request END_STREAM frame against an early response.
        while True:
            message = await receive()
            if message.get("type") == "http.disconnect":
                return
            if message.get("type") == "http.request" and not message.get("more_body", False):
                break

        path = scope["path"]
        state_version = scope.get("state", {}).get("version")
        self.state_versions.append(state_version)
        client = scope.get("client")
        self.client_ports.append((path, self.version, client[1] if client else None))

        if path == f"/{self.mount}/version":
            await self._send_json(
                send,
                200,
                {
                    "mount": self.mount,
                    "version": self.version,
                    "state_version": state_version,
                    "startup_count": self.startup_count,
                },
            )
            return

        if path == f"/{self.mount}/create":
            if self.create_status >= 400:
                await self._send_json(
                    send,
                    self.create_status,
                    {"error": "create_unavailable", "version": self.version},
                )
            else:
                await self._send_json(
                    send,
                    self.create_status,
                    {"created": True, "id": 1000 + self.startup_count, "version": self.version},
                )
            return

        if path == f"/{self.mount}/query":
            query = scope.get("query_string", b"").decode("ascii", "replace")
            await self._send_json(
                send,
                200,
                {
                    "mount": self.mount,
                    "version": self.version,
                    "query": query,
                    "results": [f"{self.mount}-result-{i}" for i in range(3)],
                },
            )
            return

        if path == f"/{self.mount}/download":
            await self._download(send)
            return

        await self._send_json(
            send,
            404,
            {"error": "not_found", "path": path, "version": self.version},
        )

    async def _download(self, send: Any) -> None:
        import asyncio

        self.active_streams += 1
        try:
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"application/octet-stream")],
                }
            )
            for index in range(4):
                chunk = f"{self.version}-chunk-{index}-".encode() * 64
                await send({"type": "http.response.body", "body": chunk, "more_body": True})
                if index == 0:
                    self.stream_started.set()
                await asyncio.sleep(0.05)
            # The transfer stays open here until the test releases it, proving
            # the switch does not tear down the old generation's response.
            await self.release_stream.wait()
            tail = f"{self.version}-download-tail".encode()
            await send({"type": "http.response.body", "body": tail, "more_body": False})
            self.download_bodies.append(tail)
            self._record("download_finished")
        finally:
            self.active_streams -= 1


def asyncio_event() -> Any:
    import asyncio

    return asyncio.Event()


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def make_server_cert(tmp_path: Path) -> tuple[Path, Path]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "127.0.0.1")])
    now = dt.datetime.now(dt.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address("127.0.0.1")), x509.DNSName("localhost")]
            ),
            critical=False,
        )
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(key, hashes.SHA256())
    )
    cert_path = tmp_path / "server.pem"
    key_path = tmp_path / "server.key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return cert_path, key_path


def make_h2_client(base_url: str, cert_path: Path) -> httpx.AsyncClient:
    import ssl

    context = ssl.create_default_context(cafile=str(cert_path))
    context.set_alpn_protocols(["h2", "http/1.1"])
    return httpx.AsyncClient(
        base_url=base_url,
        verify=context,
        http2=True,
        timeout=httpx.Timeout(15.0),
    )


async def wait_for_control_socket(path: Path, server_task: Any) -> None:
    import asyncio

    for _ in range(250):
        if server_task.done():
            exception = server_task.exception()
            if exception is not None:
                raise exception
        try:
            reader, writer = await asyncio.open_unix_connection(str(path))
        except OSError:
            await asyncio.sleep(0.02)
        else:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
            return
    raise AssertionError("mount control socket did not become ready")


def build_manager(reports: dict[str, MountApp], search: MountApp, **kwargs: Any) -> MountManager:
    return MountManager(
        {
            "/reports": {
                "current": "v2",
                "versions": {
                    "v2": reports["v2"],
                    **{key: app for key, app in reports.items() if key != "v2"},
                },
            },
            "/search": {"current": "search-v1", "versions": {"search-v1": search}},
        },
        startup_timeout=1.0,
        shutdown_timeout=10.0,
        drain_timeout=10.0,
        **kwargs,
    )


async def start_server(tmp_path: Path, manager: MountManager, *, tls: bool):
    import asyncio

    config = Config()
    config.bind = ["127.0.0.1:0"]
    config.errorlog = "-"
    config.accesslog = None
    config.keep_alive_timeout = 10
    config.graceful_timeout = 10
    control_socket = tmp_path / "mount-control.sock"
    config.mount_control_socket = str(control_socket)
    config.mount_control_socket_mode = 0o600

    cert_path = key_path = None
    if tls:
        cert_path, key_path = make_server_cert(tmp_path)
        config.certfile = str(cert_path)
        config.keyfile = str(key_path)

    sockets = config.create_sockets()
    if tls:
        port = sockets.secure_sockets[0].getsockname()[1]
        base_url = f"https://127.0.0.1:{port}"
    else:
        port = sockets.insecure_sockets[0].getsockname()[1]
        base_url = f"http://127.0.0.1:{port}"

    shutdown = asyncio.Event()
    server_task = asyncio.create_task(
        worker_serve(
            ASGIWrapper(manager),
            config,
            sockets=sockets,
            shutdown_trigger=shutdown.wait,
        )
    )
    await wait_for_control_socket(control_socket, server_task)
    return config, control_socket, base_url, cert_path, shutdown, server_task


async def stop_server(shutdown: Any, server_task: Any) -> None:
    import asyncio

    shutdown.set()
    await asyncio.wait_for(
        asyncio.gather(server_task, return_exceptions=True),
        timeout=20,
    )


def control_json(socket: Path, method: str, route: str, payload: dict[str, Any] | None = None):
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    return control_request(str(socket), method, route, body=body)


# --------------------------------------------------------------------------- #
# Full narrative acceptance (TLS + HTTP/2 multiplexing)
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_runtime_mount_switch_full_acceptance(tmp_path: Path) -> None:
    import asyncio

    v2 = MountApp("reports", "v2", create_status=503, stream_download=True)
    v1 = MountApp("reports", "v1", create_status=201)
    search = MountApp("search", "search-v1")
    bad_startup = MountApp("reports", "v3-bad", startup_mode="failed")
    slow_startup = MountApp("reports", "v4-slow", startup_mode="never")

    manager = build_manager(
        {"v2": v2, "v1": v1, "v3-bad": bad_startup, "v4-slow": slow_startup}, search
    )
    config, socket_path, base_url, cert_path, shutdown, server_task = await start_server(
        tmp_path, manager, tls=True
    )

    try:
        # --- Operator inspects the versions each mount is serving. ----------
        status, payload = await asyncio.to_thread(control_json, socket_path, "GET", "/mounts")
        assert status == 200 and payload["ok"] is True
        mounts = {mount["name"]: mount for mount in payload["mounts"]}
        assert mounts["reports"]["current_version"] == "v2"
        assert mounts["reports"]["versions"] == ["v2", "v1", "v3-bad", "v4-slow"]
        assert mounts["search"]["current_version"] == "search-v1"

        cli_rc = await asyncio.to_thread(
            mount_cli_main, ["--socket", str(socket_path), "list", "--json"]
        )
        assert cli_rc == 0

        client = make_h2_client(base_url, cert_path)
        try:
            # Baseline: faulty reports create returns 503; version endpoint and
            # search are healthy on the original versions.
            response = await client.get("/reports/version")
            assert response.status_code == 200
            assert response.json() == {
                "mount": "reports",
                "version": "v2",
                "state_version": "v2",
                "startup_count": 1,
            }
            warm_client_port = v2.client_ports[-1][2]

            response = await client.post("/reports/create")
            assert response.status_code == 503
            assert response.json()["version"] == "v2"

            response = await client.get("/search/version")
            assert response.status_code == 200
            assert response.json()["version"] == "search-v1"

            # Search keeps serving throughout the whole operation.
            stop_search = asyncio.Event()
            search_statuses: list[int] = []

            async def search_workload() -> None:
                while not stop_search.is_set():
                    result = await client.get("/search/query", params={"q": "incident"})
                    search_statuses.append(result.status_code)
                    await asyncio.sleep(0.02)

            search_task = asyncio.create_task(search_workload())

            # A long reports download is in flight on the warm HTTP/2
            # connection and pinned to the faulty v2 generation.
            download_task = asyncio.create_task(client.get("/reports/download"))
            await asyncio.wait_for(v2.stream_started.wait(), timeout=5.0)
            await asyncio.sleep(0.2)
            assert v2.active_streams == 1
            assert not download_task.done()

            # --- A bad standby fails explicitly and leaves v2 in service. --
            status, failed = await asyncio.to_thread(
                control_json,
                socket_path,
                "POST",
                "/mounts/reports/switch",
                {"version": "v3-bad"},
            )
            assert status == 422
            assert failed["ok"] is False
            assert failed["error"] == "startup_failed"
            assert failed["current"]["current_version"] == "v2"

            cli_rc = await asyncio.to_thread(
                mount_cli_main,
                ["--socket", str(socket_path), "switch", "reports", "v3-bad", "--json"],
            )
            assert cli_rc == 4

            # --- A standby that never reports startup times out atomically. --
            started = time.monotonic()
            status, timed_out = await asyncio.to_thread(
                control_json,
                socket_path,
                "POST",
                "/mounts/reports/switch",
                {"version": "v4-slow", "timeout": 0.3},
            )
            elapsed = time.monotonic() - started
            assert status == 504
            assert timed_out["error"] == "startup_timeout"
            assert timed_out["current"]["current_version"] == "v2"
            assert elapsed < 5.0

            # The current (faulty) version still receives requests.
            response = await client.post("/reports/create")
            assert response.status_code == 503
            assert response.json()["version"] == "v2"

            # The operator can retry and switch to the configured good standby
            # through the bundled CLI.  The call returns at the commit point,
            # while the old download is still transferring.
            cli_rc = await asyncio.to_thread(
                mount_cli_main,
                ["--socket", str(socket_path), "switch", "reports", "v1", "--json"],
            )
            assert cli_rc == 0

            status, current = await asyncio.to_thread(
                control_json, socket_path, "GET", "/mounts/reports"
            )
            assert status == 200
            assert current["mount"]["current_version"] == "v1"
            assert current["mount"]["draining"][0]["version"] == "v2"

            # New streams on the SAME warm HTTP/2 connection now reach v1.
            response = await client.get("/reports/version")
            assert response.status_code == 200
            body = response.json()
            assert body["version"] == "v1"
            assert body["state_version"] == "v1"
            same_connection_port = v1.client_ports[-1][2]
            assert (
                same_connection_port == warm_client_port
            ), "post-switch request used a different TCP connection"

            response = await client.post("/reports/create")
            assert response.status_code == 201
            assert response.json()["version"] == "v1"

            # Search is still the original application with its own state.
            response = await client.get("/search/version")
            assert response.status_code == 200
            assert response.json()["version"] == "search-v1"
            assert response.json()["state_version"] == "search-v1"
            search_port = search.client_ports[-1][2]
            assert search_port == warm_client_port  # multiplexed on the same conn

            # The old download is still running on v2 and was not disconnected.
            assert not download_task.done()
            assert v2.active_streams == 1

            # A brand-new connection also uses the standby.
            async with make_h2_client(base_url, cert_path) as fresh_client:
                response = await fresh_client.get("/reports/version")
                assert response.json()["version"] == "v1"
                response = await fresh_client.post("/reports/create")
                assert response.status_code == 201

            # Let the old download finish normally; no client retry needed.
            v2.release_stream.set()
            download_response = await asyncio.wait_for(download_task, timeout=15.0)
            assert download_response.status_code == 200
            assert b"v2-download-tail" in download_response.content
            assert b"v2-chunk-" in download_response.content
            assert v2.download_bodies == [b"v2-download-tail"]

            stop_search.set()
            await asyncio.wait_for(search_task, timeout=10.0)
            assert len(search_statuses) > 10
            assert all(status_code == 200 for status_code in search_statuses)

            # Wait for the background drain and the single old shutdown via CLI.
            cli_rc = await asyncio.to_thread(
                mount_cli_main,
                ["--socket", str(socket_path), "wait", "reports", "--timeout", "10"],
            )
            assert cli_rc == 0
            assert v2.shutdown_count == 1
            assert v1.shutdown_count == 0
            assert bad_startup.shutdown_count == 0
            assert slow_startup.shutdown_count == 0

            # The old shutdown happens strictly after the download finished.
            v2_kinds = [kind for kind, _version, _ts in v2.events]
            assert v2_kinds.count("shutdown") == 1
            assert v2_kinds.index("download_finished") < v2_kinds.index("shutdown")

            # Every request saw the state established by its own generation's
            # ASGI startup.
            assert all(version == "v2" for _path, version, _port in v2.client_ports)
            assert all(state == "v2" for state in v2.state_versions)
            assert all(version == "v1" for _path, version, _port in v1.client_ports)
            assert all(state == "v1" for state in v1.state_versions)
            assert all(version == "search-v1" for _path, version, _port in search.client_ports)
            assert all(state == "search-v1" for state in search.state_versions)

            # Status reports the drained old generation as closed.
            status, payload = await asyncio.to_thread(control_json, socket_path, "GET", "/mounts")
            reports_mount = {m["name"]: m for m in payload["mounts"]}["reports"]
            assert reports_mount["current_version"] == "v1"
            assert reports_mount["draining"] == []
        finally:
            await client.aclose()

        # Process shutdown performs the remaining lifespans exactly once.
        await stop_server(shutdown, server_task)
        assert v1.startup_count == 1
        assert v1.shutdown_count == 1
        assert search.startup_count == 1
        assert search.shutdown_count == 1
        assert v2.shutdown_count == 1
    finally:
        if not server_task.done():
            shutdown.set()
            await asyncio.gather(server_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_switch_wait_drain_blocks_until_old_download_completes(tmp_path: Path) -> None:
    """The CLI --wait switch returns success only after old generation exits."""
    import asyncio

    v2 = MountApp("reports", "v2", create_status=503, stream_download=True)
    v1 = MountApp("reports", "v1", create_status=201)
    search = MountApp("search", "search-v1")
    manager = build_manager({"v2": v2, "v1": v1}, search)
    _config, socket_path, base_url, _cert, shutdown, server_task = await start_server(
        tmp_path, manager, tls=False
    )
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=httpx.Timeout(15.0)) as client:
            response = await client.get("/reports/version")
            assert response.json()["version"] == "v2"

            download_task = asyncio.create_task(client.get("/reports/download"))
            await asyncio.wait_for(v2.stream_started.wait(), timeout=5.0)

            # The operator runs the blocking switch with --wait; it cannot
            # return while the old download is transferring.
            switch_cli = asyncio.create_task(
                asyncio.to_thread(
                    mount_cli_main,
                    [
                        "--socket",
                        str(socket_path),
                        "switch",
                        "reports",
                        "v1",
                        "--wait",
                        "--drain-timeout",
                        "10",
                        "--json",
                    ],
                )
            )
            await asyncio.sleep(0.5)
            assert not switch_cli.done()

            # Commit has happened: new requests (HTTP/1.1 keep-alive here) hit
            # the standby even though the old stream is still open.
            status, current = await asyncio.to_thread(
                control_json, socket_path, "GET", "/mounts/reports"
            )
            assert status == 200
            assert current["mount"]["current_version"] == "v1"
            response = await client.get("/reports/version")
            assert response.json()["version"] == "v1"
            assert not download_task.done()

            v2.release_stream.set()
            download_response = await asyncio.wait_for(download_task, timeout=15.0)
            assert download_response.status_code == 200
            assert b"v2-download-tail" in download_response.content

            cli_rc = await asyncio.wait_for(switch_cli, timeout=20.0)
            assert cli_rc == 0
            assert v2.shutdown_count == 1
            assert v1.shutdown_count == 0

            kinds = [kind for kind, _v, _t in v2.events]
            assert kinds.index("download_finished") < kinds.index("shutdown")

        await stop_server(shutdown, server_task)
        assert v1.shutdown_count == 1
        assert search.shutdown_count == 1
    finally:
        if not server_task.done():
            shutdown.set()
            await asyncio.gather(server_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_mount_manager_path_semantics_and_direct_switch() -> None:
    """Unit-level checks for mount matching, root_path and 404 semantics."""
    import asyncio

    from hypercorn.mount_manager import MountManager

    class EchoApp:
        def __init__(self, name: str) -> None:
            self.name = name
            self.state_value = f"state-{name}"
            self.shutdowns = 0

        async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
            if scope["type"] == "lifespan":
                while True:
                    message = await receive()
                    if message["type"] == "lifespan.startup":
                        scope["state"]["marker"] = self.state_value
                        await send({"type": "lifespan.startup.complete"})
                    elif message["type"] == "lifespan.shutdown":
                        self.shutdowns += 1
                        await send({"type": "lifespan.shutdown.complete"})
                        return
                return
            body = json.dumps(
                {
                    "app": self.name,
                    "path": scope["path"],
                    "root_path": scope["root_path"],
                    "state": scope.get("state", {}).get("marker"),
                }
            ).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})

    apix = EchoApp("apix")
    api = EchoApp("api")
    root_app = EchoApp("root")
    manager = MountManager({"/api/x": apix, "/api": api, "/": root_app})

    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    lifespan_sent: list[dict[str, Any]] = []

    async def lifespan_receive() -> dict[str, Any]:
        return await queue.get()

    async def lifespan_send(message: dict[str, Any]) -> None:
        lifespan_sent.append(message)

    lifespan_task = asyncio.create_task(
        manager(
            {"type": "lifespan", "asgi": {"version": "3.0"}, "state": {}},
            lifespan_receive,
            lifespan_send,
        )
    )
    await queue.put({"type": "lifespan.startup"})
    for _ in range(100):
        if any(m["type"] == "lifespan.startup.complete" for m in lifespan_sent):
            break
        await asyncio.sleep(0.01)
    assert any(m["type"] == "lifespan.startup.complete" for m in lifespan_sent)

    async def call(path: str) -> tuple[int, dict[str, Any]]:
        events: list[dict[str, Any]] = []

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict[str, Any]) -> None:
            events.append(message)

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "client": None,
            "server": None,
            "state": {},
        }
        await manager(scope, receive, send)
        status = next(e["status"] for e in events if e["type"] == "http.response.start")
        body = b"".join(e.get("body", b"") for e in events if e["type"] == "http.response.body")
        return status, json.loads(body)

    status, payload = await call("/api/x/b")
    assert status == 200
    assert payload == {
        "app": "apix",
        "path": "/api/x/b",
        "root_path": "/api/x",
        "state": "state-apix",
    }

    status, payload = await call("/api/b")
    assert payload == {
        "app": "api",
        "path": "/api/b",
        "root_path": "/api",
        "state": "state-api",
    }

    status, payload = await call("/something/else")
    assert payload["app"] == "root" and payload["root_path"] == "/"

    # No mount matches a path outside all prefixes is impossible with "/"
    # configured; a manager without "/" yields the Dispatcher-style 404.
    strict_manager = MountManager({"/api": api})
    events: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        events.append(message)

    await strict_manager(
        {
            "type": "http",
            "path": "/nope",
            "root_path": "",
            "state": {},
            "method": "GET",
            "headers": [],
            "query_string": b"",
        },
        receive,
        send,
    )
    assert events[0]["status"] == 404

    await queue.put({"type": "lifespan.shutdown"})
    await asyncio.wait_for(lifespan_task, timeout=5)
    assert apix.shutdowns == 1
    assert api.shutdowns == 1
    assert root_app.shutdowns == 1


@pytest.mark.asyncio
async def test_switch_requires_explicit_startup_complete(tmp_path: Path) -> None:
    """A candidate whose lifespan returns without startup.complete is rejected."""
    import asyncio

    from hypercorn.mount_manager import MountManager, MountStartupError

    class SilentLifespanApp:
        version = "silent"

        async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
            if scope["type"] == "lifespan":
                # Consume startup but never send lifespan.startup.complete.
                await receive()
                return
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", b"2")],
                }
            )
            await send({"type": "http.response.body", "body": b"ok"})

    class HealthyApp:
        version = "healthy"

        def __init__(self) -> None:
            self.shutdowns = 0

        async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
            if scope["type"] == "lifespan":
                while True:
                    message = await receive()
                    if message["type"] == "lifespan.startup":
                        await send({"type": "lifespan.startup.complete"})
                    elif message["type"] == "lifespan.shutdown":
                        self.shutdowns += 1
                        await send({"type": "lifespan.shutdown.complete"})
                        return

    current = HealthyApp()
    manager = MountManager(
        {
            "/reports": {
                "current": "healthy",
                "versions": {"healthy": current, "silent": SilentLifespanApp()},
            }
        },
        startup_timeout=1.0,
        shutdown_timeout=5.0,
    )
    # Boot the initial healthy generation through the root lifespan.
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return await queue.get()

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    lifespan_task = asyncio.create_task(
        manager({"type": "lifespan", "asgi": {"version": "3.0"}, "state": {}}, receive, send)
    )
    await queue.put({"type": "lifespan.startup"})
    for _ in range(100):
        if any(m["type"] == "lifespan.startup.complete" for m in sent):
            break
        await asyncio.sleep(0.01)

    with pytest.raises(MountStartupError):
        await manager.switch("reports", "silent")

    status = manager.mount_status("reports")["mount"]
    assert status["current_version"] == "healthy"
    assert status["in_flight"] == 0

    await manager.aclose()
    await queue.put({"type": "lifespan.shutdown"})
    await asyncio.wait_for(lifespan_task, timeout=5)
    assert current.shutdowns == 1
