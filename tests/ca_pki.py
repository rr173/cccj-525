from __future__ import annotations

import ipaddress
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID


def _private_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _name(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _fingerprint(certificate: x509.Certificate) -> str:
    return ":".join(f"{byte:02X}" for byte in certificate.fingerprint(hashes.SHA256()))


def _write_key(path: Path, key: rsa.RSAPrivateKey) -> None:
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )


def _write_certificate(path: Path, certificate: x509.Certificate) -> None:
    path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))


def _root(common_name: str, directory: Path) -> tuple[x509.Certificate, rsa.RSAPrivateKey, Path]:
    key = _private_key()
    name = _name(common_name)
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    cert_path = directory / f"{common_name}.ca.pem"
    key_path = directory / f"{common_name}.ca.key.pem"
    _write_certificate(cert_path, certificate)
    _write_key(key_path, key)
    return certificate, key, cert_path


def _leaf(
    common_name: str,
    ca_certificate: x509.Certificate,
    ca_key: rsa.RSAPrivateKey,
    directory: Path,
) -> tuple[Path, Path]:
    key = _private_key()
    subject = _name(common_name)
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_certificate.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    cert_path = directory / f"{common_name}.leaf.pem"
    key_path = directory / f"{common_name}.leaf.key.pem"
    _write_certificate(cert_path, certificate)
    _write_key(key_path, key)
    return cert_path, key_path


@dataclass
class PKI:
    directory: Path
    server_cert: Path
    server_key: Path
    control_socket: Path
    fingerprints: dict[str, str] = field(default_factory=dict)
    trust_files: dict[str, Path] = field(default_factory=dict)
    leaf_files: dict[str, tuple[Path, Path]] = field(default_factory=dict)


def generate_pki(tmp_path: Path) -> PKI:
    directory = tmp_path / "pki"
    directory.mkdir(parents=True, exist_ok=True)

    old_ca, old_key, old_ca_file = _root("old-client-ca", directory)
    new_ca, new_key, new_ca_file = _root("new-client-ca", directory)
    shared_ca, shared_key, shared_ca_file = _root("shared-client-ca", directory)

    old_leaf = _leaf("old-terminal", old_ca, old_key, directory)
    new_leaf = _leaf("new-terminal", new_ca, new_key, directory)
    shared_leaf = _leaf("shared-terminal", shared_ca, shared_key, directory)

    server_key = _private_key()
    server_name = _name("127.0.0.1")
    now = datetime.now(timezone.utc)
    server_certificate = (
        x509.CertificateBuilder()
        .subject_name(server_name)
        .issuer_name(server_name)
        .public_key(server_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address("127.0.0.1")), x509.DNSName("localhost")]
            ),
            critical=False,
        )
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]),
            critical=False,
        )
        .sign(server_key, hashes.SHA256())
    )
    server_cert_path = directory / "server.pem"
    server_key_path = directory / "server.key.pem"
    _write_certificate(server_cert_path, server_certificate)
    _write_key(server_key_path, server_key)

    initial_trust = directory / "initial-client-trust.pem"
    initial_trust.write_bytes(old_ca_file.read_bytes() + shared_ca_file.read_bytes())
    new_trust = directory / "new-client-trust.pem"
    new_trust.write_bytes(new_ca_file.read_bytes() + shared_ca_file.read_bytes())
    bad_trust = directory / "bad-client-trust.pem"
    bad_trust.write_bytes(
        new_ca_file.read_bytes()
        + shared_ca_file.read_bytes()
        + b"-----BEGIN CERTIFICATE-----\nnot-a-valid-certificate\n-----END CERTIFICATE-----\n"
    )

    return PKI(
        directory=directory,
        server_cert=server_cert_path,
        server_key=server_key_path,
        control_socket=tmp_path / "ca-control.sock",
        fingerprints={
            "old": _fingerprint(old_ca),
            "new": _fingerprint(new_ca),
            "shared": _fingerprint(shared_ca),
        },
        trust_files={
            "initial": initial_trust,
            "new": new_trust,
            "bad": bad_trust,
        },
        leaf_files={
            "old": old_leaf,
            "new": new_leaf,
            "shared": shared_leaf,
        },
    )
