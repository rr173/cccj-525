from __future__ import annotations

import asyncio
import json
import socket
import ssl

import h2.config
import h2.connection
import h2.events
import httpx
import pytest

from hypercorn.app_wrappers import ASGIWrapper
from hypercorn.asyncio.run import worker_serve
from hypercorn.ca_cli import control_request, main as ca_cli_main
from hypercorn.config import Config
from ..ca_pki import generate_pki, PKI


class UploadApp:
    def __init__(self) -> None:
        self.hold_started = asyncio.Event()
        self.release_hold = asyncio.Event()
        self.hold_byte_count: int | None = None
        self.uploads: list[tuple[str, int]] = []

    async def __call__(self, scope: dict, receive: object, send: object) -> None:
        if scope["type"] != "http":  # type: ignore[index]
            return

        receive_call = receive  # type: ignore[assignment]
        send_call = send  # type: ignore[assignment]
        path = scope["path"]  # type: ignore[index]

        async def send_json(status: int, payload: dict[str, object]) -> None:
            body = json.dumps(payload).encode("utf-8")
            await send_call(
                {
                    "type": "http.response.start",
                    "status": status,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode("ascii")),
                    ],
                },
            )
            await send_call({"type": "http.response.body", "body": body})

        if path == "/hold":
            first = await receive_call()
            chunks = [first.get("body", b"")]
            self.hold_started.set()
            # Keep this stream inside the business application across the trust
            # rotation. The test releases it only after the new stream on the
            # same connection has been rejected.
            await self.release_hold.wait()
            while first.get("more_body"):
                message = await receive_call()
                if message["type"] == "http.request":
                    chunks.append(message.get("body", b""))
                if not message.get("more_body"):
                    break
            body = b"".join(chunks)
            self.hold_byte_count = len(body)
            await send_json(200, {"ok": True, "bytes": len(body)})
            return

        chunks = []
        while True:
            message = await receive_call()
            if message["type"] == "http.request":
                chunks.append(message.get("body", b""))
                if not message.get("more_body"):
                    break
        body = b"".join(chunks)
        self.uploads.append((path, len(body)))
        await send_json(200, {"ok": True, "bytes": len(body)})


def make_ssl_context(pki: PKI, leaf: str) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=str(pki.server_cert))
    certfile, keyfile = pki.leaf_files[leaf]
    context.load_cert_chain(certfile=str(certfile), keyfile=str(keyfile))
    context.set_alpn_protocols(["h2"])
    return context


def make_client(pki: PKI, base_url: str, leaf: str) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=base_url,
        verify=make_ssl_context(pki, leaf),
        http2=True,
        timeout=httpx.Timeout(15.0),
    )


async def wait_for_control_socket(path: object, server_task: asyncio.Task) -> None:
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
    raise AssertionError("CA control socket did not become ready")


def make_old_client_ssl_context(pki: PKI) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.VerifyMode.CERT_REQUIRED
    context.load_verify_locations(cafile=str(pki.server_cert))
    certfile, keyfile = pki.leaf_files["old"]
    context.load_cert_chain(certfile=str(certfile), keyfile=str(keyfile))
    context.set_alpn_protocols(["h2"])
    return context


def establish_tls_session(context: ssl.SSLContext, port: int) -> ssl.SSLSession:
    raw = socket.create_connection(("127.0.0.1", port), timeout=5)
    tls = context.wrap_socket(raw, server_hostname="127.0.0.1")
    session = tls.session
    tls.close()
    return session


def session_resumed_upload(
    context: ssl.SSLContext,
    port: int,
    session: ssl.SSLSession,
) -> dict[str, object]:
    body = b"session-resume"
    raw = socket.create_connection(("127.0.0.1", port), timeout=5)
    tls: ssl.SSLSocket | None = None
    try:
        try:
            tls = context.wrap_socket(raw, server_hostname="127.0.0.1", session=session)
        except (ssl.SSLError, OSError) as error:
            return {"rejected": True, "kind": "tls_handshake", "error": repr(error)}

        connection = h2.connection.H2Connection(
            config=h2.config.H2Configuration(client_side=True, header_encoding=None)
        )
        connection.initiate_connection()
        tls.sendall(connection.data_to_send())
        stream_id = connection.get_next_available_stream_id()
        connection.send_headers(
            stream_id,
            [
                (b":method", b"POST"),
                (b":path", b"/upload"),
                (b":scheme", b"https"),
                (b":authority", f"127.0.0.1:{port}".encode()),
                (b"content-length", str(len(body)).encode("ascii")),
            ],
            end_stream=False,
        )
        connection.send_data(stream_id, body, end_stream=True)
        tls.sendall(connection.data_to_send())

        tls.settimeout(5)
        status: int | None = None
        response_body = b""
        while True:
            try:
                data = tls.recv(65536)
            except (ssl.SSLError, OSError, socket.timeout) as error:
                return {
                    "rejected": status != 200,
                    "kind": "transport_error",
                    "status": status,
                    "error": repr(error),
                }
            if not data:
                return {
                    "rejected": status != 200,
                    "kind": "transport_closed",
                    "status": status,
                    "body": response_body.decode("utf-8", "replace"),
                }
            for event in connection.receive_data(data):
                if isinstance(event, h2.events.ResponseReceived):
                    headers = dict(event.headers)
                    status = int(headers[b":status"])
                elif isinstance(event, h2.events.DataReceived):
                    response_body += event.data
                elif isinstance(event, h2.events.StreamEnded):
                    return {
                        "rejected": status is not None and status >= 400,
                        "kind": "http_response",
                        "status": status,
                        "body": response_body.decode("utf-8", "replace"),
                    }
                elif isinstance(event, h2.events.ConnectionTerminated):
                    return {
                        "rejected": True,
                        "kind": "http2_goaway",
                        "status": status,
                        "error_code": event.error_code,
                    }
    except (ssl.SSLError, OSError) as error:
        return {"rejected": True, "kind": "transport_error", "error": repr(error)}
    finally:
        if tls is not None:
            try:
                tls.close()
            except OSError:
                pass
        try:
            raw.close()
        except OSError:
            pass


@pytest.mark.asyncio
async def test_runtime_ca_rotation_full_acceptance(tmp_path) -> None:
    pki = generate_pki(tmp_path)
    app = UploadApp()

    config = Config()
    config.bind = ["127.0.0.1:0"]
    config.certfile = str(pki.server_cert)
    config.keyfile = str(pki.server_key)
    config.ca_certs = str(pki.trust_files["initial"])
    config.verify_mode = ssl.VerifyMode.CERT_REQUIRED
    config.ca_control_socket = str(pki.control_socket)
    config.ca_control_socket_mode = 0o600
    config.errorlog = "-"
    config.accesslog = None
    config.keep_alive_timeout = 10
    config.graceful_timeout = 5

    sockets = config.create_sockets()
    port = sockets.secure_sockets[0].getsockname()[1]
    base_url = f"https://127.0.0.1:{port}"

    shutdown = asyncio.Event()
    server_task = asyncio.create_task(
        worker_serve(
            ASGIWrapper(app),
            config,
            sockets=sockets,
            shutdown_trigger=shutdown.wait,
        )
    )

    old_connection: httpx.AsyncClient | None = None
    shared_connection: httpx.AsyncClient | None = None
    old_tls_context: ssl.SSLContext | None = None
    old_session: ssl.SSLSession | None = None

    try:
        await wait_for_control_socket(pki.control_socket, server_task)

        status, initial = await asyncio.to_thread(
            control_request, str(pki.control_socket), "GET", "/ca/fingerprints"
        )
        assert status == 200
        assert initial["ok"] is True
        assert initial["revision"] == 0
        assert set(initial["fingerprints_sha256"]) == {
            pki.fingerprints["old"],
            pki.fingerprints["shared"],
        }

        # Pre-rotation baseline: old and shared terminals work; the successor
        # CA is not trusted by the still-running TLS context.
        async with make_client(pki, base_url, "old") as old_client:
            response = await old_client.post("/upload", content=b"old-before-rotation")
            assert response.status_code == 200

        async with make_client(pki, base_url, "shared") as shared_client:
            response = await shared_client.post("/upload", content=b"shared-before-rotation")
            assert response.status_code == 200

        async with make_client(pki, base_url, "new") as new_client:
            # The server rejects the untrusted client certificate during the
            # TLS handshake; httpcore may surface that as a connection/write
            # transport error rather than a higher-level ConnectError.
            with pytest.raises(httpx.HTTPError):
                await new_client.post("/upload", content=b"new-before-rotation")

        # Capture a resumable old-TLS session before the switch.
        old_tls_context = make_old_client_ssl_context(pki)
        old_session = await asyncio.to_thread(establish_tls_session, old_tls_context, port)

        # An unparseable certificate item must fail atomically and leave the
        # complete current trust in service.
        bad_bundle = pki.trust_files["bad"].read_bytes()
        status, invalid = await asyncio.to_thread(
            control_request,
            str(pki.control_socket),
            "POST",
            "/ca/trust",
            bad_bundle,
        )
        assert status == 422
        assert invalid["ok"] is False
        assert invalid["error"] == "invalid_trust_bundle"

        status, current = await asyncio.to_thread(
            control_request, str(pki.control_socket), "GET", "/ca/fingerprints"
        )
        assert status == 200
        assert current["revision"] == 0
        assert set(current["fingerprints_sha256"]) == {
            pki.fingerprints["old"],
            pki.fingerprints["shared"],
        }

        cli_rc = await asyncio.to_thread(
            ca_cli_main,
            [
                "--socket",
                str(pki.control_socket),
                "replace",
                "--file",
                str(pki.trust_files["bad"]),
            ],
        )
        assert cli_rc == 4
        status, current = await asyncio.to_thread(
            control_request, str(pki.control_socket), "GET", "/ca/fingerprints"
        )
        assert current["revision"] == 0

        # A warm old-client HTTP/2 connection is kept open. Its first upload
        # completes before rotation; the next upload will be multiplexed on it.
        old_connection = make_client(pki, base_url, "old")
        warm = await old_connection.post("/ping", content=b"warm-old-connection")
        assert warm.status_code == 200

        shared_connection = make_client(pki, base_url, "shared")
        warm_shared = await shared_connection.post("/ping", content=b"warm-shared-connection")
        assert warm_shared.status_code == 200

        async def shared_existing_connection_parallel() -> list[int]:
            async def one(index: int) -> int:
                # Stagger streams so some are active before, during, and after
                # the switch while all are multiplexed on the warm connection.
                await asyncio.sleep(index * 0.05)
                response = await shared_connection.post(  # type: ignore[union-attr]
                    "/upload",
                    content=f"shared-existing-{index}-".encode() * 64,
                )
                return response.status_code

            return list(await asyncio.gather(*(one(index) for index in range(8))))

        async def shared_new_connections() -> list[int]:
            statuses: list[int] = []
            for index in range(6):
                await asyncio.sleep(0.1)
                async with make_client(pki, base_url, "shared") as new_shared_client:
                    response = await new_shared_client.post(
                        "/upload",
                        content=f"shared-new-connection-{index}-".encode() * 64,
                    )
                    statuses.append(response.status_code)
            return statuses

        existing_workload_task = asyncio.create_task(shared_existing_connection_parallel())
        new_connection_workload_task = asyncio.create_task(shared_new_connections())

        hold_task = asyncio.create_task(old_connection.post("/hold", content=b"H" * 4096))
        await asyncio.wait_for(app.hold_started.wait(), timeout=5)
        # Let several overlapping shared requests land before and during switch.
        await asyncio.sleep(0.3)

        # The operator submits the replacement through the bundled CLI. The
        # successful return is the linearization point: new trust is active.
        cli_rc = await asyncio.to_thread(
            ca_cli_main,
            [
                "--socket",
                str(pki.control_socket),
                "replace",
                "--file",
                str(pki.trust_files["new"]),
                "--json",
            ],
        )
        assert cli_rc == 0

        status, active = await asyncio.to_thread(
            control_request, str(pki.control_socket), "GET", "/ca/fingerprints"
        )
        assert status == 200
        assert active["revision"] == 1
        assert set(active["fingerprints_sha256"]) == {
            pki.fingerprints["new"],
            pki.fingerprints["shared"],
        }

        # A brand-new stream on the pre-existing old HTTP/2 connection is
        # rejected before the ASGI application sees it. This is the same
        # connection carrying the still-running /hold upload.
        denied = await asyncio.wait_for(
            old_connection.post("/upload", content=b"old-new-stream-after-rotation"),
            timeout=10,
        )
        assert denied.status_code == 403
        assert denied.headers.get("x-hypercorn-client-trust") == "denied"
        assert "currently trusted client CA" in denied.text

        # The upload that was already admitted to the application keeps its
        # original admission result and runs to a normal response.
        app.release_hold.set()
        hold_response = await asyncio.wait_for(hold_task, timeout=10)
        assert hold_response.status_code == 200
        assert hold_response.json()["bytes"] == 4096
        assert app.hold_byte_count == 4096

        existing_statuses = await asyncio.wait_for(existing_workload_task, timeout=20)
        new_connection_statuses = await asyncio.wait_for(new_connection_workload_task, timeout=20)
        assert len(existing_statuses) == 8
        assert all(status_code == 200 for status_code in existing_statuses), existing_statuses
        assert len(new_connection_statuses) == 6
        assert all(
            status_code == 200 for status_code in new_connection_statuses
        ), new_connection_statuses

        await shared_connection.aclose()
        shared_connection = None
        await old_connection.aclose()
        old_connection = None

        # The successor CA now establishes new connections and uploads.
        async with make_client(pki, base_url, "new") as new_after:
            response = await new_after.post("/upload", content=b"new-after-rotation")
            assert response.status_code == 200

        # A fresh TLS handshake from the withdrawn old CA is rejected.
        async with make_client(pki, base_url, "old") as old_after:
            with pytest.raises(httpx.HTTPError):
                await old_after.post("/upload", content=b"old-fresh-connection")

        # Attempting to resume the pre-rotation TLS session cannot deliver a
        # new upload to the application: either TLS rejects the resumed old
        # credential or the per-request current-trust gate returns 403.
        assert old_tls_context is not None
        assert old_session is not None
        session_outcome = await asyncio.to_thread(
            session_resumed_upload,
            old_tls_context,
            port,
            old_session,
        )
        assert session_outcome["rejected"] is True, session_outcome
        if session_outcome.get("status") is not None:
            assert session_outcome["status"] == 403, session_outcome
            if session_outcome["status"] == 403:
                assert "currently trusted client CA" in str(session_outcome.get("body", ""))

    finally:
        if old_connection is not None:
            await old_connection.aclose()
        if shared_connection is not None:
            await shared_connection.aclose()
        shutdown.set()
        await asyncio.wait_for(
            asyncio.gather(server_task, return_exceptions=True),
            timeout=15,
        )
