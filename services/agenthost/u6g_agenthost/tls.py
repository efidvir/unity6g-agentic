"""The agent host's mutual TLS from files (specification Section 22): the certificate chain, the private key
and the trust bundle a SPIFFE helper or the site's issuer writes into the pod and renews.

- The bus: an SSL context for the Kafka clients that reads the files again at the next connection once one of
  them has changed.
- The AuthorityService: gRPC credentials that require each runtime's certificate, and read the files again
  at the next handshake once one of them has changed.

Either way a renewed certificate takes effect without a restart, and files that do not hold a chain, its key
and the authorities, as while they are being replaced, leave the current ones serving.

Files that cannot be read or do not hold what they should are refused with each problem (TlsRefused)."""

import socket
import ssl
from collections.abc import Callable
from pathlib import Path
from typing import cast

import grpc
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from u6g.generated.agenthost.agenthost_config_schema import AgentHostTls


class TlsRefused(ValueError):
    """TLS files that cannot be used: every problem found."""


def read(tls: AgentHostTls) -> tuple[bytes, bytes, bytes]:
    """The certificate chain, its key and the authorities' certificates, once they hold together; TlsRefused
    otherwise."""
    contents, problems = [], []
    for field, path in (("certificate", tls.certificate), ("key", tls.key), ("ca", tls.ca)):
        try:
            contents.append(Path(path).read_bytes())
        except OSError as err:
            problems.append(f"{field} {path}: {err.strerror or err}")
    if problems:
        raise TlsRefused("; ".join(problems))
    certificate, key, ca = contents
    try:
        chain = x509.load_pem_x509_certificates(certificate)
    except ValueError as err:
        problems.append(f"certificate {tls.certificate}: {err}")
    try:
        private = serialization.load_pem_private_key(key, password=None)
    except (ValueError, TypeError) as err:  # TypeError: a key that needs a password
        problems.append(f"key {tls.key}: {err}")
    try:
        x509.load_pem_x509_certificates(ca)
    except ValueError as err:
        problems.append(f"ca {tls.ca}: {err}")
    if problems:
        raise TlsRefused("; ".join(problems))
    der = serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    if private.public_key().public_bytes(*der) != chain[0].public_key().public_bytes(*der):
        raise TlsRefused(f"key {tls.key}: not the key of the certificate {tls.certificate}")
    return certificate, key, ca


def client_context(tls: AgentHostTls) -> ssl.SSLContext:
    """An SSL context that presents the certificate and verifies the peer against the authorities; TlsRefused
    where the files do not hold together."""
    read(tls)
    context = ssl.create_default_context(cafile=tls.ca)
    context.load_cert_chain(tls.certificate, tls.key)
    return context


def _stamps(files: tuple[Path, ...]) -> tuple[int, ...]:
    return tuple(path.stat().st_mtime_ns for path in files)


class ClientContext(ssl.SSLContext):
    """The bus's clients' SSL context: each new connection takes the context of the files as they are, read
    again once one of them has changed, so that a renewed certificate serves from the next connection on;
    connections made already keep theirs. Files that do not hold together, as while they are being replaced,
    leave the current context serving."""

    def __new__(cls, tls: AgentHostTls) -> "ClientContext":
        return super().__new__(cls, ssl.PROTOCOL_TLS_CLIENT)

    def __init__(self, tls: AgentHostTls) -> None:
        self.tls = tls
        self.files = (Path(tls.certificate), Path(tls.key), Path(tls.ca))
        try:
            stamp = _stamps(self.files)  # before the files are read, so that a change while reading is taken
        except OSError:
            stamp = ()
        self.current = client_context(tls)
        self._stamp = stamp

    def renewed(self) -> ssl.SSLContext:
        """The context of the files again where one of them changed and they hold together; the current
        one otherwise."""
        try:
            stamp = _stamps(self.files)
            if stamp != self._stamp:
                self.current = client_context(self.tls)
                self._stamp = stamp
        except (OSError, ValueError):  # files being replaced: the current ones serve until they hold together
            pass
        return self.current

    def wrap_bio(
        self,
        incoming: ssl.MemoryBIO,
        outgoing: ssl.MemoryBIO,
        server_side: bool = False,
        server_hostname: str | bytes | None = None,
        session: ssl.SSLSession | None = None,
    ) -> ssl.SSLObject:
        """asyncio's TLS for each new connection, from the renewed context."""
        return self.renewed().wrap_bio(
            incoming, outgoing, server_side=server_side, server_hostname=server_hostname, session=session
        )

    def wrap_socket(
        self,
        sock: socket.socket,
        server_side: bool = False,
        do_handshake_on_connect: bool = True,
        suppress_ragged_eofs: bool = True,
        server_hostname: str | bytes | None = None,
        session: ssl.SSLSession | None = None,
    ) -> ssl.SSLSocket:
        """A socket's TLS for each new connection, from the renewed context."""
        return self.renewed().wrap_socket(
            sock,
            server_side=server_side,
            do_handshake_on_connect=do_handshake_on_connect,
            suppress_ragged_eofs=suppress_ragged_eofs,
            server_hostname=server_hostname,
            session=session,
        )


class ServerCredentials:
    """The AuthorityService's credentials, the files read again once they change."""

    def __init__(self, tls: AgentHostTls) -> None:
        self.tls = tls
        self.files = (Path(tls.certificate), Path(tls.key), Path(tls.ca))
        self._stamp: tuple[int, ...] = ()

    def _stamps(self) -> tuple[int, ...]:
        return _stamps(self.files)

    def _configuration(self) -> grpc.ServerCertificateConfiguration:
        certificate, key, ca = read(self.tls)
        return grpc.ssl_server_certificate_configuration([(key, certificate)], root_certificates=ca)

    def _fetch(self) -> grpc.ServerCertificateConfiguration | None:
        """At each handshake: the files again where one changed, else None, which keeps the current ones."""
        try:
            stamp = self._stamps()
            if stamp == self._stamp:
                return None
            configuration = self._configuration()
        except (OSError, ValueError):  # files being replaced: the current ones serve until they hold together
            return None
        self._stamp = stamp
        return configuration

    def credentials(self) -> grpc.ServerCredentials:
        """The credentials from the files as they are; TlsRefused where they do not hold together."""
        try:
            stamp = self._stamps()  # before the files are read, so that a change while reading them is taken
        except OSError:
            stamp = ()
        configuration = self._configuration()
        self._stamp = stamp
        # gRPC takes None from the fetcher as no change, which its type stubs leave out
        fetch = cast(Callable[[], grpc.ServerCertificateConfiguration], self._fetch)
        return grpc.dynamic_ssl_server_credentials(configuration, fetch, require_client_authentication=True)
