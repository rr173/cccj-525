from __future__ import annotations

import ssl
from datetime import datetime, timedelta, timezone

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from hypercorn.ca_trust import (
    build_trust_version,
    ClientTrustManager,
    parse_pem_trust_bundle,
    TrustBundleError,
)
from hypercorn.config import Config


def _key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _name(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _ca_certificate(common_name: str) -> tuple[x509.Certificate, rsa.RSAPrivateKey, bytes]:
    key = _key()
    name = _name(common_name)
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    pem = certificate.public_bytes(serialization.Encoding.PEM)
    return certificate, key, pem


def _leaf(
    common_name: str,
    ca_certificate: x509.Certificate,
    ca_key: rsa.RSAPrivateKey,
) -> tuple[x509.Certificate, bytes]:
    key = _key()
    subject = _name(common_name)
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_certificate.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    return certificate, certificate.public_bytes(serialization.Encoding.DER)


def test_parse_bundle_fingerprints_and_reject_bad_item() -> None:
    old_ca, _, old_pem = _ca_certificate("old-ca")
    new_ca, _, new_pem = _ca_certificate("new-ca")
    bundle = old_pem + new_pem

    certificates = parse_pem_trust_bundle(bundle)
    assert [item.subject for item in certificates] == [
        old_ca.subject.rfc4514_string(),
        new_ca.subject.rfc4514_string(),
    ]
    assert all(len(item.fingerprint_sha256.split(":")) == 32 for item in certificates)
    assert certificates[0].fingerprint_sha256 == (
        ":".join(f"{b:02X}" for b in old_ca.fingerprint(hashes.SHA256()))
    )

    bad_bundle = (
        old_pem
        + b"-----BEGIN CERTIFICATE-----\nnot-a-valid-certificate\n-----END CERTIFICATE-----\n"
    )
    with pytest.raises(TrustBundleError, match="Certificate item at line"):
        parse_pem_trust_bundle(bad_bundle)

    with pytest.raises(TrustBundleError, match="no parseable"):
        parse_pem_trust_bundle(b"not a PEM bundle\n")


@pytest.mark.asyncio
async def test_manager_replacement_is_atomic(tmp_path) -> None:
    server_key = _key()
    server_name = _name("server")
    now = datetime.now(timezone.utc)
    server_cert = (
        x509.CertificateBuilder()
        .subject_name(server_name)
        .issuer_name(server_name)
        .public_key(server_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .sign(server_key, hashes.SHA256())
    )
    cert_path = tmp_path / "server.pem"
    key_path = tmp_path / "server.key"
    cert_path.write_bytes(server_cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        server_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )

    old_ca, old_key, old_pem = _ca_certificate("old-ca")
    new_ca, new_key, new_pem = _ca_certificate("new-ca")
    shared_ca, shared_key, shared_pem = _ca_certificate("shared-ca")
    initial_path = tmp_path / "ca.pem"
    initial_path.write_bytes(old_pem + shared_pem)

    config = Config()
    config.certfile = str(cert_path)
    config.keyfile = str(key_path)
    config.ca_certs = str(initial_path)
    config.verify_mode = ssl.VerifyMode.CERT_REQUIRED

    manager = ClientTrustManager(config)
    assert manager.current.revision == 0
    assert {item.subject for item in manager.current.certificates} == {
        old_ca.subject.rfc4514_string(),
        shared_ca.subject.rfc4514_string(),
    }

    old_leaf, old_der = _leaf("old-terminal", old_ca, old_key)
    new_leaf, new_der = _leaf("new-terminal", new_ca, new_key)
    shared_leaf, shared_der = _leaf("shared-terminal", shared_ca, shared_key)

    assert manager.authorize_peer_certificate(old_der).subject == old_ca.subject.rfc4514_string()
    assert manager.authorize_peer_certificate(shared_der) is not None
    with pytest.raises(PermissionError):
        manager.authorize_peer_certificate(new_der)

    invalid = (
        new_pem + shared_pem + b"-----BEGIN CERTIFICATE-----\nbroken\n-----END CERTIFICATE-----\n"
    )
    with pytest.raises(TrustBundleError):
        await manager.replace_pem(invalid)

    assert manager.current.revision == 0
    assert set(manager.current.fingerprints_sha256) == {
        ":".join(f"{b:02X}" for b in old_ca.fingerprint(hashes.SHA256())),
        ":".join(f"{b:02X}" for b in shared_ca.fingerprint(hashes.SHA256())),
    }

    version = await manager.replace_pem(new_pem + shared_pem)
    assert version.revision == 1
    assert set(version.fingerprints_sha256) == {
        ":".join(f"{b:02X}" for b in new_ca.fingerprint(hashes.SHA256())),
        ":".join(f"{b:02X}" for b in shared_ca.fingerprint(hashes.SHA256())),
    }
    assert manager.authorize_peer_certificate(new_der).subject == new_ca.subject.rfc4514_string()
    assert manager.authorize_peer_certificate(shared_der) is not None
    with pytest.raises(PermissionError):
        manager.authorize_peer_certificate(old_der)


def test_build_version_requires_ssl() -> None:
    with pytest.raises(TrustBundleError, match="SSL is not enabled"):
        build_trust_version(Config(), b"", revision=1, require_certificates=False)
