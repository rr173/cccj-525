Client CA rotation
==================

Hypercorn can rotate the client certificate trust store of a running
single-process asyncio HTTPS service without changing the listening address
or restarting the process. This is intended for mutual TLS deployments in
which terminal certificates are issued directly by distinct self-signed
client root CAs.

Enable the local control socket by setting ``ca_control_socket`` or passing
``--ca-control-socket``:

.. code-block:: console

    $ hypercorn \
        --certfile /etc/hypercorn/server.pem \
        --keyfile /etc/hypercorn/server.key \
        --ca-certs /etc/hypercorn/client-ca.pem \
        --verify-mode CERT_REQUIRED \
        --bind 0.0.0.0:8443 \
        --ca-control-socket /run/hypercorn/ca-control.sock \
        app:app

The socket is created with mode ``0600`` by default. Use
``--ca-control-socket-mode 0660`` (or the ``ca_control_socket_mode`` config
value, as an integer octal mode) when the control client runs as a member of
the socket's group.

Query the active trust
----------------------

The bundled ``hypercorn-ca`` command reports the SHA-256 fingerprint of every
CA certificate currently effective in the process:

.. code-block:: console

    $ hypercorn-ca --socket /run/hypercorn/ca-control.sock fingerprints
    revision: 0
    certificate_count: 2
    AA:BB:...:CC
      subject: CN=retained-client-ca
      issuer:  CN=retained-client-ca
    DD:EE:...:FF
      subject: CN=old-client-ca
      issuer:  CN=old-client-ca

The same information is available as JSON over the Unix socket:

.. code-block:: console

    $ curl -sS --unix-socket /run/hypercorn/ca-control.sock \
        http://localhost/ca/fingerprints

Submit a replacement PEM bundle
-------------------------------

The replacement file must be a PEM bundle containing the complete new trust
set (for example, the successor CA plus every CA that remains trusted).
Submit it with the CLI:

.. code-block:: console

    $ hypercorn-ca --socket /run/hypercorn/ca-control.sock \
        replace --file /etc/hypercorn/new-client-ca.pem

Or with ``curl``:

.. code-block:: console

    $ curl -sS --unix-socket /run/hypercorn/ca-control.sock \
        -X POST \
        -H 'Content-Type: application/x-pem-file' \
        --data-binary @/etc/hypercorn/new-client-ca.pem \
        http://localhost/ca/trust

The server parses every ``CERTIFICATE`` PEM item and builds the replacement
TLS context before publishing the new trust version. If any certificate item
cannot be parsed, the control request returns HTTP ``422`` with
``ok: false`` and an ``invalid_trust_bundle`` error. The previous trust
version remains active and its fingerprints are returned in the error
response. A successful response contains the new revision and fingerprint
list; the switch has already happened when that response is returned.

Request and connection semantics
--------------------------------

After a successful rotation:

* New TLS handshakes use the new trust context. A certificate signed only by
  a withdrawn CA fails certificate verification during the handshake or its
  asynchronous client-authentication phase.
* TLS session resumption cannot carry the old trust forward. New sessions use
  the replacement context and session/ticket settings; a resumed attempt that
  falls back to a full handshake is checked against the new CA bundle.
* Every new HTTP request or stream on an already established HTTP/2 connection
  is checked against the active trust using the certificate presented for that
  connection. A withdrawn client receives an explicit ``403 Forbidden``
  response with the ``X-Hypercorn-Client-Trust: denied`` header before the
  ASGI application is started.
* A request that had already entered the ASGI application before the rotation
  keeps its original admission decision and is allowed to finish and receive
  its normal response. This applies to long uploads multiplexed on an existing
  HTTP/2 connection as well as parallel streams from a CA present in both trust
  versions.

The rotation mechanism is implemented for the Linux asyncio worker with one
worker process. Starting the control socket with ``workers > 1`` raises a
startup error because each worker would otherwise have separate process-local
control state. Use one worker for this deployment, or run a separate control
socket and rotation workflow per worker.

The control API changes the running process only. The configured
``ca_certs`` path is not rewritten by ``hypercorn-ca``; update that file as
part of the deployment configuration if the new trust must also survive a
process restart.
