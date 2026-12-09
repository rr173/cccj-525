.. _gzip_requests:

Gzip request bodies
===================

Hypercorn can accept request bodies encoded with a single
``Content-Encoding: gzip`` header and present the decompressed bytes to the
ASGI application.  This is opt-in and is intended for deployments such as
device ingestion where large sampling batches are compressed before being
sent over HTTP/2.

Configuration
-------------

Enable the feature and set the maximum total decompressed request size in
bytes:

.. code-block:: python

    from hypercorn.config import Config
    from hypercorn.asyncio import serve

    config = Config()
    config.bind = ["0.0.0.0:8000"]
    config.gzip_request_enabled = True
    config.gzip_request_max_size = 128 * 1024 * 1024  # 128 MiB

    await serve(app, config)

The same values can be set in a TOML configuration file:

.. code-block:: toml

    bind = ["0.0.0.0:8000"]
    gzip_request_enabled = true
    gzip_request_max_size = 134217728

Or on the command line:

.. code-block:: console

    hypercorn --config hypercorn.toml myapp:app \
        --gzip-request \
        --gzip-request-max-size 134217728

Passing ``--gzip-request-max-size`` without ``--gzip-request`` also enables
the feature.  The configuration aliases ``gzip_request``,
``gzip_request_max_body_size``, and
``gzip_request_max_decompressed_size`` are accepted for convenience.

Behavior
--------

For an eligible gzip request Hypercorn:

1. streams the compressed bytes through a validating gzip decoder;
2. supports multiple consecutive gzip members in one upload, with member
   boundaries independent of HTTP/2 frame boundaries;
3. spools the decompressed bytes to a temporary file instead of retaining the
   complete request in worker memory;
4. waits until the complete upload has been validated and the decompressed
   size is within the limit;
5. only then starts the ASGI application and replays the original bytes
   through the normal ``http.request`` receive messages;
6. removes ``Content-Encoding`` from the scope headers and rewrites an
   existing ``Content-Length`` to the decompressed byte count.

The application therefore reads the uncompressed sampling data through the
standard ASGI interface and does not need to know that the transport used
gzip.

Requests without ``Content-Encoding: gzip``, requests with another content
coding, and requests sent while the feature is disabled use the normal
Hypercorn path unchanged.  In particular, when the feature is disabled the
compressed bytes are still passed to the application exactly as received.

Errors and connection handling
------------------------------

The request is rejected before the business application is started when:

* a gzip checksum or trailer is invalid -> ``400 Bad Request``;
* the gzip stream is truncated -> ``400 Bad Request``;
* non-gzip bytes follow the final gzip member -> ``400 Bad Request``;
* the total decompressed size exceeds
  ``gzip_request_max_size`` -> ``413 Payload Too Large``.

A client reset or cancellation before validation completes also prevents the
application from being called.  HTTP/2 multiplexing remains available while a
large upload is in progress, and the connection continues to serve later
streams after a rejected or cancelled upload.

Memory
------

Decoding and ASGI replay use bounded chunks and a temporary spool file.  A
96 MiB incompressible batch can therefore be accepted with a 128 MiB limit
without retaining the decompressed body in the asyncio worker's resident
memory.  Applications should still read request bodies in chunks and avoid
accumulating them when calculating checksums or other summaries.
