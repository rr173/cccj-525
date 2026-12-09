"""Streaming validation and spooling for gzip request bodies.

The request gate validates a complete, possibly multi-member gzip stream before
the ASGI application is started.  Decompressed bytes are written to a
temporary file so that a large request does not have to be retained in the
worker's resident memory.
"""

from __future__ import annotations

import zlib
from tempfile import TemporaryFile
from typing import BinaryIO

GZIP_MAGIC = b"\x1f\x8b"
# Keep both decoder output and ASGI replay chunks small.  The ASGI queue only
# needs a few of these chunks to provide back-pressure to the application.
CHUNK_SIZE = 64 * 1024
DEFAULT_MAX_DECOMPRESSED_SIZE = 128 * 1024 * 1024


class GzipRequestError(Exception):
    """The gzip request cannot be accepted."""

    def __init__(self, status_code: int, detail: str) -> None:
        self.status_code = status_code
        self.detail = detail
        super().__init__(detail)


class GzipRequestGate:
    """Incrementally decode one or more consecutive gzip members.

    The decoded bytes are spooled to a temporary file.  ``finish`` performs
    the end-of-stream validation; ``read`` is then used to replay the complete
    decompressed body through the normal ASGI receive interface.
    """

    def __init__(self, max_decompressed_size: int, chunk_size: int = CHUNK_SIZE) -> None:
        if max_decompressed_size <= 0:
            raise ValueError("gzip_request_max_size must be positive")
        self.max_decompressed_size = max_decompressed_size
        self.chunk_size = chunk_size
        self._spool: BinaryIO = TemporaryFile(mode="w+b")
        self._decoder = zlib.decompressobj(31)
        self._decompressed_size = 0
        self._member_count = 0
        self._closed = False

    @property
    def decompressed_size(self) -> int:
        return self._decompressed_size

    @property
    def member_count(self) -> int:
        return self._member_count

    def feed(self, data: bytes) -> None:
        """Decode one protocol body chunk and spool its output."""
        if self._closed:
            raise RuntimeError("gzip request gate is closed")
        if not data:
            return

        remaining = data
        while remaining:
            # A decoder which reached end-of-member has consumed its input.
            # Any bytes supplied by the next protocol chunk start a new member.
            if self._decoder.eof:
                self._decoder = zlib.decompressobj(31)

            decoder = self._decoder
            try:
                output = decoder.decompress(remaining, self.chunk_size)
            except zlib.error as error:
                raise GzipRequestError(400, "Invalid gzip request body") from error

            if output:
                self._decompressed_size += len(output)
                if self._decompressed_size > self.max_decompressed_size:
                    raise GzipRequestError(
                        413,
                        "Decompressed gzip request body exceeds the configured limit",
                    )
                self._spool.write(output)

            if decoder.eof:
                self._member_count += 1
                trailing = decoder.unused_data
                if not trailing:
                    return

                # A boundary can split the two-byte gzip magic across frames.
                if trailing == GZIP_MAGIC[:1]:
                    self._decoder = zlib.decompressobj(31)
                    remaining = trailing
                    continue

                if not trailing.startswith(GZIP_MAGIC):
                    raise GzipRequestError(400, "Unexpected data after gzip request body")

                self._decoder = zlib.decompressobj(31)
                remaining = trailing
                continue

            unconsumed_tail = decoder.unconsumed_tail
            if unconsumed_tail:
                # The output limit was reached before all input was consumed.
                remaining = unconsumed_tail
                continue

            return

    def finish(self) -> int:
        """Validate the final member and rewind the spool for replay."""
        if self._closed:
            raise RuntimeError("gzip request gate is closed")
        if not self._decoder.eof:
            raise GzipRequestError(400, "Truncated gzip request body")
        self._spool.flush()
        self._spool.seek(0)
        return self._decompressed_size

    def read(self, size: int) -> bytes:
        return self._spool.read(size)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._spool.close()


def is_gzip_content_encoding(headers: list[tuple[bytes, bytes]]) -> bool:
    """Return true only for a single exact ``Content-Encoding: gzip``."""
    encodings = [
        value.strip().lower() for name, value in headers if name.lower() == b"content-encoding"
    ]
    return len(encodings) == 1 and encodings[0] == b"gzip"
