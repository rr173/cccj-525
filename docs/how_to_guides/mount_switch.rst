.. _mount_switch:

Runtime switching of mounted application versions
===================================================

A single Hypercorn process can serve several ASGI applications on different
path prefixes (see :ref:`dispatch_apps`).  When one mounted application has a
bad release, restarting the worker or reloading the application replaces the
worker process and can disconnect clients in the middle of long downloads.

``MountManager`` provides per-mount **versioned generations** with an in-process
control socket, so the faulty mount can be switched to a configured standby
version inside the original process and on the original listening address:

* the standby application runs its ASGI lifespan startup and must report an
  explicit ``lifespan.startup.complete`` before it receives any request;
* the active mount pointer is then swapped atomically.  New requests --
  including new streams on connections that were opened before the switch,
  such as multiplexed HTTP/2 connections -- are handled by the standby;
* requests already handed to the previous generation keep running there to
  completion.  Once every response has been sent and every application call has
  ended, the previous generation receives exactly one
  ``lifespan.shutdown``;
* each generation gets its own lifespan ``state``, so old requests, new
  requests and untouched mounts observe the state established by their own
  application's startup;
* a startup failure or timeout leaves the current version serving and the
  switch can be retried.

The mechanism is implemented for the Linux asyncio worker with one worker
process.  Configuring ``mount_control_socket`` with ``workers > 1`` raises a
startup error, because each worker would own separate mount state.

Configuring the mounts
----------------------

Build a ``MountManager`` with an ordered mapping of mount path to versions.
The order has the same significance as in ``DispatcherMiddleware`` (more
specific prefixes first), and path matching and ``root_path`` rewriting are
identical:

.. code-block:: python

    from hypercorn.mount_manager import MountManager

    manager = MountManager(
        {
            "/reports": {
                "current": "v2-new",
                "versions": {
                    "v2-new": reports_v2_app,   # faulty release currently live
                    "v1-stable": reports_v1_app,  # configured standby
                },
            },
            "/search": {
                "current": "search-v1",
                "versions": {"search-v1": search_app},
            },
        },
        startup_timeout=10.0,
        shutdown_timeout=30.0,
    )

The served application is the manager itself; Hypercorn wraps it normally:

.. code-block:: console

    $ hypercorn service:manager \
        --bind 127.0.0.1:8080 \
        --mount-control-socket /run/hypercorn/mount-control.sock

The control socket is created with mode ``0600`` by default; use
``--mount-control-socket-mode 0660`` (or the ``mount_control_socket_mode``
config value) for group access.  The equivalent ``Config`` attributes are
``mount_control_socket`` and ``mount_control_socket_mode``; the TOML/Python
config keys and the ``HYPERCORN_MOUNT_CONTROL_SOCKET`` environment variable
(for the CLI) use the same names.

Version specs may be ASGI application instances, async ASGI callables,
classes to instantiate, zero-argument factories (sync or async), or import
strings such as ``"service.apps:ReportV1"``.  Versions can also be added at
runtime with ``manager.register_version("/reports", "v1-stable", app)``.

Inspecting the current versions
-------------------------------

The bundled ``hypercorn-mount`` command talks to the control socket:

.. code-block:: console

    $ hypercorn-mount --socket /run/hypercorn/mount-control.sock list
    MOUNT    CURRENT       IN-FLIGHT  DRAINING  VERSIONS
    reports  v2-new                 3  -         v2-new, v1-stable *
    search   search-v1              0  -         search-v1 *

Pass ``--json`` for machine-readable output.  The same JSON is available over
the Unix socket with plain HTTP:

.. code-block:: console

    $ curl -sS --unix-socket /run/hypercorn/mount-control.sock http://localhost/mounts
    $ curl -sS --unix-socket /run/hypercorn/mount-control.sock http://localhost/mounts/reports

Each mount status includes the active version, every configured version label,
the number of requests currently inside the active generation, and the
generations still draining (with their in-flight counts and shutdown state).

Switching to a configured standby
---------------------------------

.. code-block:: console

    $ hypercorn-mount --socket /run/hypercorn/mount-control.sock \
        switch reports v1-stable --json
    {
      "ok": true,
      "mount": "/reports",
      "previous_version": "v2-new",
      "current_version": "v1-stable",
      "switched": true,
      "old_shutdown": "pending",
      "wait_drain": false
    }

The command returns as soon as the standby has started successfully and the
active pointer has moved -- the linearization point at which new requests use
the standby.  The previous generation then drains in the background.  Use
``--wait`` to block the command until the old generation has drained and run
its ASGI shutdown (optionally with ``--drain-timeout``); use
``hypercorn-mount wait reports --timeout 30`` to wait for an in-progress
background drain.

Equivalent control API calls:

.. code-block:: console

    $ curl -sS --unix-socket /run/hypercorn/mount-control.sock \
        -X POST -H 'Content-Type: application/json' \
        -d '{"version": "v1-stable"}' \
        http://localhost/mounts/reports/switch

    # Start an ad-hoc application from an import spec instead of a registered label
    $ curl -sS --unix-socket /run/hypercorn/mount-control.sock \
        -X POST -H 'Content-Type: application/json' \
        -d '{"application": "service.apps:ReportV1", "app_version": "v1-stable"}' \
        http://localhost/mounts/reports/switch

``timeout`` (seconds) bounds the standby startup wait; ``wait`` and
``drain_timeout`` control the drain wait.  The API also accepts the
``/v1/mounts/...`` and ``/api/mounts/...`` route prefixes.

Failure and retry
-----------------

The candidate lifespan is supervised exactly like a server startup: it must
send ``lifespan.startup.complete`` within the timeout.  If it sends
``lifespan.startup.failed``, its lifespan call raises, or the timeout expires,
the control request fails (HTTP ``422`` for startup failure / unknown version,
``504`` for startup timeout, and the CLI exits non-zero).  The candidate is
discarded, the active mount is unchanged, and the error response includes the
current mount status.  The operator can immediately issue another switch, for
example to the known-good standby:

.. code-block:: console

    $ hypercorn-mount --socket ... switch reports v3-broken   # exits 4, v2 stays
    $ hypercorn-mount --socket ... switch reports v1-stable     # exits 0

Request and connection semantics
--------------------------------

* The manager is the stable root ASGI application passed to Hypercorn; it
  resolves the active generation per request.  A connection object (including
  an HTTP/2 connection multiplexing many streams) keeps using the same root
  application, so a brand-new stream on a long-lived connection is dispatched
  through the current pointer after the commit.
* Each request captures the generation it is dispatched to.  A slow download
  started before the switch continues to be handled by the old application;
  the client receives the complete response without retry or reconnect.
* The drain counter is incremented around the generation's ASGI call and
  decremented when that call returns.  The final response messages are awaited
  through Hypercorn's send path inside the call.  Only at zero in-flight is
  ``lifespan.shutdown`` delivered, and it is delivered at most once per
  generation (idempotent under concurrent waiters and process shutdown).
* While a standby is starting and while the old generation is draining, all
  other mounts (for example ``/search``) and all other connections continue
  normally.
* Mount matching and ``root_path`` behavior are unchanged from
  ``DispatcherMiddleware``; existing URLs keep working.

Persistence and operations
---------------------------

The control change is process-local: it does not edit the application module
or configuration file.  To make the rollback survive a process restart, keep
the known-good version as the configured ``current`` (or update the service
configuration/deployment) before restarting.  A complete runnable example with
instrumented report/search applications, a CLI wrapper and an HTTP/2
same-connection check is shipped under
``ops/mount_switch_service/`` in the source tree, and the behavior is covered
by ``tests/asyncio/test_mount_switch.py``.
