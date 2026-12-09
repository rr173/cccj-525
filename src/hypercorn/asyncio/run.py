from __future__ import annotations

import asyncio
import platform
import signal
import ssl
import sys
from collections.abc import Awaitable, Callable
from functools import partial
from multiprocessing.synchronize import Event as EventType
from os import getpid
from random import randint
from socket import AF_UNIX, socket
from typing import Any

from .lifespan import Lifespan
from .statsd import StatsdLogger
from .tcp_server import TCPServer
from .udp_server import UDPServer
from .worker_context import WorkerContext
from ..ca_control import CaControlServer
from ..ca_trust import ClientTrustManager
from ..config import Config, Sockets
from ..mount_control import MountControlServer
from ..mount_manager import extract_mount_manager
from ..path_control import PathControlServer
from ..path_manager import PathSetManager
from ..typing import AppWrapper, LifespanState
from ..utils import (
    check_multiprocess_shutdown_event,
    load_application,
    raise_shutdown,
    repr_socket_addr,
    ShutdownError,
)

try:
    from asyncio import Runner
except ImportError:
    from taskgroup import Runner  # type: ignore

try:
    from asyncio import TaskGroup
except ImportError:
    from taskgroup import TaskGroup  # type: ignore

if sys.version_info < (3, 11):
    from exceptiongroup import BaseExceptionGroup


def _share_socket(sock: socket) -> socket:
    # Windows requires the socket be explicitly shared across
    # multiple workers (processes).
    from socket import fromshare  # type: ignore

    sock_data = sock.share(getpid())  # type: ignore
    return fromshare(sock_data)


async def worker_serve(
    app: AppWrapper,
    config: Config,
    *,
    sockets: Sockets | None = None,
    shutdown_trigger: Callable[..., Awaitable] | None = None,
) -> None:
    config.set_statsd_logger_class(StatsdLogger)

    loop = asyncio.get_event_loop()

    if shutdown_trigger is None:
        signal_event = asyncio.Event()

        def _signal_handler(*_: Any) -> None:  # noqa: N803
            signal_event.set()

        for signal_name in {"SIGINT", "SIGTERM", "SIGBREAK"}:
            if hasattr(signal, signal_name):
                try:
                    loop.add_signal_handler(getattr(signal, signal_name), _signal_handler)
                except NotImplementedError:
                    # Add signal handler may not be implemented on Windows
                    signal.signal(getattr(signal, signal_name), _signal_handler)

        shutdown_trigger = signal_event.wait

    lifespan_state: LifespanState = {}
    lifespan = Lifespan(app, config, loop, lifespan_state)

    lifespan_task = loop.create_task(lifespan.handle_lifespan())
    await lifespan.wait_for_startup()
    if lifespan_task.done():
        exception = lifespan_task.exception()
        if exception is not None:
            raise exception

    trust_manager: ClientTrustManager | None = None
    ca_control_server: CaControlServer | None = None
    if config.ca_control_socket is not None:
        if not config.ssl_enabled:
            raise RuntimeError("ca_control_socket requires an SSL/TLS enabled configuration")
        if config.workers > 1:
            raise RuntimeError(
                "ca_control_socket supports only the single-worker asyncio deployment; "
                "use one worker or configure a per-worker control socket"
            )
        trust_manager = ClientTrustManager(config)
        config.client_trust_manager = trust_manager
        ca_control_server = CaControlServer(
            trust_manager,
            config.ca_control_socket,
            mode=config.ca_control_socket_mode,
        )
        await ca_control_server.start()
        await config.log.info(
            "Client CA control socket listening on unix:%s", config.ca_control_socket
        )

    mount_control_server: MountControlServer | None = None
    if config.mount_control_socket is not None:
        if config.workers > 1:
            raise RuntimeError(
                "mount_control_socket supports only the single-worker asyncio deployment; "
                "use one worker or configure a per-worker control socket"
            )
        mount_manager = extract_mount_manager(app)
        if mount_manager is None:
            raise RuntimeError(
                "mount_control_socket requires the served ASGI application to be a "
                "MountManager (or an ASGIWrapper around one)"
            )
        mount_manager.set_logger(config.log)
        mount_control_server = MountControlServer(
            mount_manager,
            config.mount_control_socket,
            mode=config.mount_control_socket_mode,
            log=config.log,
        )
        await mount_control_server.start()
        await config.log.info(
            "Mount control socket listening on unix:%s", config.mount_control_socket
        )

    if sockets is None:
        sockets = config.create_sockets()

    ssl_handshake_timeout = None
    if config.ssl_enabled:
        ssl_context = (
            trust_manager.dynamic_context
            if trust_manager is not None
            else config.create_ssl_context()
        )
        ssl_handshake_timeout = config.ssl_handshake_timeout

    max_requests = None
    if config.max_requests is not None:
        max_requests = config.max_requests + randint(0, config.max_requests_jitter)
    context = WorkerContext(max_requests)
    server_tasks: set[asyncio.Task] = set()

    async def _server_callback(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task(loop)
        server_tasks.add(task)
        task.add_done_callback(server_tasks.discard)
        await TCPServer(app, loop, config, context, lifespan_state, reader, writer)

    path_manager: PathSetManager | None = None
    path_control_server: PathControlServer | None = None
    # Accept the primary knob name plus descriptive aliases used by operators
    # and verifiers.
    path_control_socket_path = (
        getattr(config, "path_control_socket", None)
        or getattr(config, "uds_path_control_socket", None)
        or getattr(config, "listen_path_control_socket", None)
        or getattr(config, "path_set_control_socket", None)
    )
    path_control_socket_mode = (
        getattr(config, "path_control_socket_mode", None)
        or getattr(config, "uds_path_control_socket_mode", None)
        or 0o600
    )
    if path_control_socket_path is not None:
        if config.workers > 1:
            raise RuntimeError(
                "path_control_socket supports only the single-worker asyncio deployment; "
                "use one worker or configure a per-worker control socket"
            )
        path_manager = PathSetManager(
            loop,
            _server_callback,
            backlog=config.backlog,
            log=config.log,
        )

    servers = []
    for sock in sockets.secure_sockets:
        if config.workers > 1 and platform.system() == "Windows":
            sock = _share_socket(sock)

        servers.append(
            await asyncio.start_server(
                _server_callback,
                backlog=config.backlog,
                ssl=ssl_context,
                sock=sock,
                ssl_handshake_timeout=ssl_handshake_timeout,
            )
        )
        bind = repr_socket_addr(sock.family, sock.getsockname())
        await config.log.info(f"Running on https://{bind} (CTRL + C to quit)")

    for sock in sockets.insecure_sockets:
        if config.workers > 1 and platform.system() == "Windows":
            sock = _share_socket(sock)

        if path_manager is not None and sock.family == AF_UNIX:
            # Unix domain data listeners are owned by the PathSetManager so the
            # complete path set can be migrated at runtime without restarting.
            await path_manager.adopt_socket(sock, initial=True)
            bind = repr_socket_addr(sock.family, sock.getsockname())
            await config.log.info(f"Running on http://{bind} (path-managed UDS) (CTRL + C to quit)")
            continue

        servers.append(
            await asyncio.start_server(_server_callback, backlog=config.backlog, sock=sock)
        )
        bind = repr_socket_addr(sock.family, sock.getsockname())
        await config.log.info(f"Running on http://{bind} (CTRL + C to quit)")

    for sock in sockets.quic_sockets:
        if config.workers > 1 and platform.system() == "Windows":
            sock = _share_socket(sock)

        _, protocol = await loop.create_datagram_endpoint(
            lambda: UDPServer(app, loop, config, context, lifespan_state), sock=sock
        )
        task = loop.create_task(protocol.run())
        server_tasks.add(task)
        task.add_done_callback(server_tasks.discard)
        bind = repr_socket_addr(sock.family, sock.getsockname())
        await config.log.info(f"Running on https://{bind} (QUIC) (CTRL + C to quit)")

    if path_manager is not None and path_control_socket_path is not None:
        path_control_server = PathControlServer(
            path_manager,
            path_control_socket_path,
            mode=path_control_socket_mode,
            log=config.log,
        )
        await path_control_server.start()
        await config.log.info(
            "UDS path-set control socket listening on unix:%s", path_control_socket_path
        )

    try:
        async with TaskGroup() as task_group:
            task_group.create_task(raise_shutdown(shutdown_trigger))
            task_group.create_task(raise_shutdown(context.terminate.wait))
    except BaseExceptionGroup as error:
        _, other_errors = error.split((ShutdownError, KeyboardInterrupt))
        if other_errors is not None:
            raise other_errors
    except (ShutdownError, KeyboardInterrupt):
        pass
    finally:
        await context.terminated.set()

        for server in servers:
            server.close()
            await server.wait_closed()

        if ca_control_server is not None:
            await ca_control_server.close()

        if mount_control_server is not None:
            await mount_control_server.close()

        if path_control_server is not None:
            await path_control_server.close()

        if path_manager is not None:
            await path_manager.aclose()

        try:
            gathered_server_tasks = asyncio.gather(*server_tasks)
            await asyncio.wait_for(gathered_server_tasks, config.graceful_timeout)
        except asyncio.TimeoutError:
            pass
        finally:
            # Retrieve the Gathered Tasks Cancelled Exception, to
            # prevent a warning that this hasn't been done.
            gathered_server_tasks.exception()

            await lifespan.wait_for_shutdown()
            lifespan_task.cancel()
            await lifespan_task


def asyncio_worker(
    config: Config, sockets: Sockets | None = None, shutdown_event: EventType | None = None
) -> None:
    app = load_application(config.application_path, config.wsgi_max_body_size)

    shutdown_trigger = None
    if shutdown_event is not None:
        shutdown_trigger = partial(check_multiprocess_shutdown_event, shutdown_event, asyncio.sleep)

    if config.workers > 1 and platform.system() == "Windows":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())  # type: ignore

    _run(
        partial(worker_serve, app, config, sockets=sockets),
        debug=config.debug,
        shutdown_trigger=shutdown_trigger,
    )


def uvloop_worker(
    config: Config, sockets: Sockets | None = None, shutdown_event: EventType | None = None
) -> None:
    try:
        import uvloop
    except ImportError as error:
        raise Exception("uvloop is not installed") from error

    app = load_application(config.application_path, config.wsgi_max_body_size)

    shutdown_trigger = None
    if shutdown_event is not None:
        shutdown_trigger = partial(check_multiprocess_shutdown_event, shutdown_event, asyncio.sleep)

    _run(
        partial(worker_serve, app, config, sockets=sockets),
        debug=config.debug,
        shutdown_trigger=shutdown_trigger,
        loop_factory=uvloop.new_event_loop,
    )


def _run(
    main: Callable,
    *,
    debug: bool = False,
    shutdown_trigger: Callable[..., Awaitable[None]] | None = None,
    loop_factory: Callable[[], asyncio.AbstractEventLoop] | None = None,
) -> None:
    with Runner(debug=debug, loop_factory=loop_factory) as runner:
        runner.get_loop().set_exception_handler(_exception_handler)
        runner.run(main(shutdown_trigger=shutdown_trigger))


def _exception_handler(loop: asyncio.AbstractEventLoop, context: dict) -> None:
    exception = context.get("exception")
    if isinstance(exception, ssl.SSLError):
        pass  # Handshake failure
    else:
        loop.default_exception_handler(context)
