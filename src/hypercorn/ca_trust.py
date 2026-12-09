from __future__ import annotations

import asyncio
import re
import ssl
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TYPE_CHECKING

from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed448, ed25519, padding, rsa

if TYPE_CHECKING:
    from .config import Config

PEM_BEGIN_RE = re.compile(rb"^-----BEGIN ([A-Z0-9 _-]+)-----$")
MAX_PEM_ITEM_LABEL = 128


class TrustBundleError(ValueError):
    """Raised when a submitted PEM trust bundle cannot be parsed atomically."""


class ClientTrustDenied(PermissionError):
    """Raised when a connection's client certificate is not in the active trust."""

    def __init__(self, message: str, *, code: str = "client_ca_not_trusted") -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class TrustCertificate:
    certificate: x509.Certificate
    der: bytes
    fingerprint_sha256: str
    subject: str
    issuer: str

    def to_dict(self) -> dict[str, str]:
        return {
            "fingerprint_sha256": self.fingerprint_sha256,
            "subject": self.subject,
            "issuer": self.issuer,
        }


@dataclass(frozen=True)
class TrustVersion:
    revision: int
    pem: bytes
    certificates: tuple[TrustCertificate, ...]
    ssl_context: ssl.SSLContext

    @property
    def fingerprints_sha256(self) -> list[str]:
        return [certificate.fingerprint_sha256 for certificate in self.certificates]

    def to_status_dict(self) -> dict[str, Any]:
        return {
            "revision": self.revision,
            "certificate_count": len(self.certificates),
            "fingerprints_sha256": self.fingerprints_sha256,
            "certificates": [certificate.to_dict() for certificate in self.certificates],
        }


def fingerprint_sha256(certificate: x509.Certificate) -> str:
    digest = certificate.fingerprint(hashes.SHA256())
    return ":".join(f"{byte:02X}" for byte in digest)


def parse_pem_trust_bundle(pem: bytes) -> tuple[TrustCertificate, ...]:
    """Parse every PEM certificate item.

    A malformed certificate block raises :class:`TrustBundleError` before the
    caller is allowed to replace the active version.
    """
    if not isinstance(pem, (bytes, bytearray)):
        raise TrustBundleError("PEM trust bundle must be bytes")

    certificates: list[TrustCertificate] = []
    seen_der: set[bytes] = set()
    lines = bytes(pem).splitlines()
    index = 0

    while index < len(lines):
        line = lines[index].strip()
        match = PEM_BEGIN_RE.match(line)
        if match is None:
            index += 1
            continue

        label = match.group(1).strip()
        start_line = index + 1
        if len(label) > MAX_PEM_ITEM_LABEL:
            raise TrustBundleError(f"PEM item at line {start_line} has an invalid label")

        end_marker = f"-----END {label.decode('ascii')}-----".encode("ascii")
        block_lines = [lines[index]]
        index += 1
        while index < len(lines):
            current = lines[index].strip()
            block_lines.append(lines[index])
            index += 1
            if current == end_marker:
                break
        else:
            raise TrustBundleError(
                f"PEM {label.decode('ascii', 'replace')} item starting at line {start_line} "
                "is missing its END marker"
            )

        if label != b"CERTIFICATE":
            # The trust file is a certificate bundle; unrelated PEM blocks do
            # not affect client CA validation.
            continue

        block = b"\n".join(block_lines) + b"\n"
        try:
            certificate = x509.load_pem_x509_certificate(block)
        except Exception as error:
            raise TrustBundleError(
                f"Certificate item at line {start_line} could not be parsed: {error}"
            ) from error

        der = certificate.public_bytes(serialization.Encoding.DER)
        if der in seen_der:
            continue
        seen_der.add(der)
        certificates.append(
            TrustCertificate(
                certificate=certificate,
                der=der,
                fingerprint_sha256=fingerprint_sha256(certificate),
                subject=certificate.subject.rfc4514_string(),
                issuer=certificate.issuer.rfc4514_string(),
            )
        )

    if not certificates:
        raise TrustBundleError("PEM trust file contains no parseable CERTIFICATE items")
    return tuple(certificates)


def build_trust_version(
    config: Config,
    pem: bytes,
    *,
    revision: int,
    require_certificates: bool = True,
) -> TrustVersion:
    if pem:
        certificates = parse_pem_trust_bundle(pem)
        ssl_context = config.create_ssl_context(ca_pem=pem)
        if ssl_context is None:
            raise TrustBundleError("SSL is not enabled in the Hypercorn configuration")
        # A client trust store is only meaningful when peer certificates are
        # verified at the TLS layer as well as by the per-request gate.
        if config.verify_mode is None:
            ssl_context.verify_mode = ssl.VerifyMode.CERT_REQUIRED
        # Do not allow TLS session tickets/IDs from an older trust generation
        # to bypass a rotation. Clients fall back to a full handshake, where
        # the new CA bundle rejects withdrawn certificates.
        ssl_context.options |= ssl.OP_NO_TICKET
    else:
        if require_certificates:
            raise TrustBundleError("PEM trust file is empty")
        certificates = ()
        ssl_context = config.create_ssl_context()
        if ssl_context is None:
            raise TrustBundleError("SSL is not enabled in the Hypercorn configuration")

    return TrustVersion(
        revision=revision,
        pem=bytes(pem),
        certificates=certificates,
        ssl_context=ssl_context,
    )


def _signature_is_valid(leaf: x509.Certificate, ca: x509.Certificate) -> bool:
    if leaf == ca:
        return True

    public_key = ca.public_key()
    signature = leaf.signature
    tbs_bytes = leaf.tbs_certificate_bytes
    hash_algorithm = leaf.signature_hash_algorithm

    try:
        if isinstance(public_key, rsa.RSAPublicKey):
            if hash_algorithm is None:
                return False
            try:
                public_key.verify(
                    signature,
                    tbs_bytes,
                    padding.PKCS1v15(),
                    hash_algorithm,
                )
            except InvalidSignature:
                # RSA-PSS is uncommon for these direct roots but accepting it
                # keeps the gate robust for interoperable certificate bundles.
                public_key.verify(
                    signature,
                    tbs_bytes,
                    padding.PSS(
                        mgf=padding.MGF1(hash_algorithm),
                        salt_length=padding.PSS.MAX_LENGTH,
                    ),
                    hash_algorithm,
                )
        elif isinstance(public_key, ec.EllipticCurvePublicKey):
            if hash_algorithm is None:
                return False
            public_key.verify(signature, tbs_bytes, ec.ECDSA(hash_algorithm))
        elif isinstance(public_key, ed25519.Ed25519PublicKey):
            public_key.verify(signature, tbs_bytes)
        elif isinstance(public_key, ed448.Ed448PublicKey):
            public_key.verify(signature, tbs_bytes)
        else:
            return False
    except (InvalidSignature, TypeError, ValueError):
        return False
    return True


def certificate_is_trusted(
    leaf_der: bytes,
    version: TrustVersion,
) -> TrustCertificate | None:
    try:
        leaf = x509.load_der_x509_certificate(leaf_der)
    except Exception:
        return None

    now = datetime.now(timezone.utc)
    try:
        if leaf.not_valid_before_utc > now or leaf.not_valid_after_utc < now:
            return None
    except AttributeError:  # cryptography older than 42
        naive_now = datetime.utcnow()  # noqa: DTZ003
        if leaf.not_valid_before > naive_now or leaf.not_valid_after < naive_now:
            return None

    for trusted in version.certificates:
        ca = trusted.certificate
        if leaf.issuer != ca.subject:
            continue
        if _signature_is_valid(leaf, ca):
            return trusted
    return None


class RotatingSSLContext(ssl.SSLContext):
    """SSLContext facade that always uses the active trust version.

    asyncio's SSL protocol calls ``wrap_bio`` when accepting a connection.
    Resolving the delegate at that moment means replacements take effect for
    every subsequently accepted TLS connection without changing the listening
    socket or its address.
    """

    def __new__(cls, manager: ClientTrustManager) -> RotatingSSLContext:
        # The C SSLContext constructor interprets its first argument as the
        # protocol; the manager is supplied to __init__ below.
        return super().__new__(cls, ssl.PROTOCOL_TLS_SERVER)

    def __init__(self, manager: ClientTrustManager) -> None:
        self._trust_manager = manager

    def wrap_bio(
        self,
        incoming: ssl.MemoryBIO,
        outgoing: ssl.MemoryBIO,
        server_side: bool = False,
        server_hostname: str | None = None,
    ) -> ssl.SSLObject:
        context = self._trust_manager.current.ssl_context
        return context.wrap_bio(
            incoming,
            outgoing,
            server_side=server_side,
            server_hostname=server_hostname,
        )


class ClientTrustManager:
    """Owns the immutable active trust version and serializes replacements."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self._lock = asyncio.Lock()
        initial_pem = b""
        if config.ca_certs is not None:
            initial_pem = Path(config.ca_certs).read_bytes()
        self._current = build_trust_version(
            config,
            initial_pem,
            revision=0,
            require_certificates=False,
        )
        self.dynamic_context = RotatingSSLContext(self)

    @property
    def current(self) -> TrustVersion:
        return self._current

    async def replace_pem(self, pem: bytes) -> TrustVersion:
        if not isinstance(pem, (bytes, bytearray)):
            raise TrustBundleError("PEM trust bundle must be bytes")
        pem = bytes(pem)

        async with self._lock:
            # Build and validate the complete replacement before touching the
            # active reference. A failure here leaves the current version live.
            try:
                next_version = build_trust_version(
                    self.config,
                    pem,
                    revision=self._current.revision + 1,
                )
            except TrustBundleError:
                raise
            except Exception as error:
                raise TrustBundleError(f"New PEM trust bundle is invalid: {error}") from error
            self._current = next_version
            return next_version

    def authorize_peer_certificate(self, peer_der: bytes | None) -> TrustCertificate:
        if not peer_der:
            raise ClientTrustDenied("No client certificate was presented")
        trusted = certificate_is_trusted(peer_der, self._current)
        if trusted is None:
            raise ClientTrustDenied(
                "Client certificate is not signed by a currently trusted client CA"
            )
        return trusted
