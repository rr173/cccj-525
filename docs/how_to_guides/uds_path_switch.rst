.. _uds_path_switch:

Runtime migration of Unix domain socket listen paths
====================================================

A single Linux asyncio Hypercorn worker can serve HTTP over several Unix domain
sockets (``-b unix:/run/service/old-primary.sock -b unix:/run/service/shared.sock``).
When the proxy entry point migrates to a new set of paths, editing the listen
list in the run configuration does **not** change the sockets of the already
running process: old paths keep accepting connections and the new paths cannot
be connected.  Restarting the worker would also interrupt in-flight transfers
and the steady traffic on the shared path.

``PathSetManager`` keeps the effective UDS path set inside the original
``worker_serve`` process and exposes a local owner-only HTTP/JSON control socket
(``PathControlServer`` / the ``hypercorn-path`` CLI).  The operator submits the
**complete target collection** in one operation and receives the result together
with the set that is actually effective:

* every operation must retain at least one currently active path (the shared
  migration path); an empty set or a full replacement is rejected without
  touching the listeners;
* every new path is ``bind(2)`` + ``listen(2)`` on a raw socket first and is
  only registered with the asyncio loop at commit time.  If any candidate is
  already occupied by another service (``EADDRINUSE``) or cannot listen, the
  whole operation fails: candidates created by the attempt are closed and their
  pathnames removed (free candidates become bindable again), pre-existing
  occupants are never unlinked and keep serving, and candidate requests can
  never reach the application because no candidate is accepted before commit;
* on success the new asyncio servers are added, then the listening sockets of
  paths leaving the set are closed and their pathnames unlinked immediately.
  Closing an ``asyncio.Server`` stops accepting new connections but leaves
  already accepted connections (for example a large download entering through a
  retired path) running to completion;
* the switch result is returned at the commit point, before drained downloads
  finish.  A retired pathname is released synchronously, so another process can
  bind it immediately and serve new connections while the old connection still
  finishes on the previous socket inode.

The mechanism is implemented for the Linux asyncio worker with one worker
process.  Configuring ``path_control_socket`` with ``workers > 1`` raises a
startup error because the path-set state is in-process.

Configuration
-------------

Set ``path_control_socket`` (and optionally ``path_control_socket_mode``) on
``Config``, or pass ``--path-control-socket`` /
``--path-control-socket-mode`` to the ``hypercorn`` CLI, and start the process
with the **starting** UDS bind list::

    from hypercorn.config import Config
    from hypercorn.app_wrappers import ASGIWrapper
    from hypercorn.asyncio.run import worker_serve

    config = Config()
    config.bind = [
        "unix:/run/hypercorn/old-primary.sock",
        "unix:/run/hypercorn/shared.sock",
    ]
    config.path_control_socket = "/run/hypercorn/path-control.sock"

    sockets = config.create_sockets()
    await worker_serve(ASGIWrapper(app), config, sockets=sockets)

The initial UDS sockets are adopted by the manager automatically; non-UDS binds
(TCP) keep using Hypercorn's normal server loop.

Operator workflow
-----------------

Inspect the effective set::

    hypercorn-path --socket /run/hypercorn/path-control.sock status --json
    curl -sS --unix-socket /run/hypercorn/path-control.sock http://localhost/paths

Submit the complete target set (shared path retained)::

    hypercorn-path --socket /run/hypercorn/path-control.sock apply \
        /run/hypercorn/shared.sock \
        /run/hypercorn/new-primary.sock \
        /run/hypercorn/new-secondary.sock --json

Equivalent HTTP call::

    curl -sS --unix-socket /run/hypercorn/path-control.sock \
      -X POST -H 'Content-Type: application/json' \
      -d '{"paths":["/run/hypercorn/shared.sock",
                     "/run/hypercorn/new-primary.sock",
                     "/run/hypercorn/new-secondary.sock"]}' \
      http://localhost/paths/apply

The success payload contains ``effective`` (the set actually live, in submitted
order), ``added``, ``removed`` and ``retained``.  A conflict or listen failure
returns HTTP 409 with ``error: "path_bind_failed"`` and per-path ``failures``;
the response also carries the unchanged ``effective`` set.  The CLI exits with
``0`` on success and ``4`` for an explicit server-side rejection.

A runnable deployment, Chinese operations manual and acceptance tests are
shipped under ``ops/uds_path_switch_service/`` and
``tests/asyncio/test_uds_path_switch.py``.
