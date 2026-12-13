"""The runtime's identity from the node's SPIRE agent (specification Annex B and Section 22.2): the X.509 SVID
of the SPIFFE Workload API at SPIFFE_ENDPOINT_SOCKET, for the runtime's clients and its flow port.

- The client (WorkloadIdentity) follows FetchX509SVID, the Workload API's stream of the workload's SVIDs, with
  the header the API requires on every call (workload.spiffe.io: true), and takes the first SVID of each
  answer, the workload's default: its SPIFFE ID, its certificate chain, its key, and the authorities of its
  trust domain with those of the federated ones. An answer that does not hold together is refused with each
  problem and the current SVID stays; a lost stream is followed again after a delay that doubles up to the
  retry ceiling.
- Each SVID taken has a version of its own. The flow port's credentials fetch the current SVID at each new
  handshake once the version changed (grpc.dynamic_ssl_server_credentials); a client's channel opens again
  with the current credentials once the version changed (RotatingChannel), the calls in flight ending on the
  channel they began on, which closes after a grace.
- The SPIFFE ID authenticates a peer: gRPC gives it as peer_spiffe_id of the session's auth context. A client
  also checks the server's certificate against the name it dials, as gRPC does, so a capability's SPIRE entry
  names the DNS names its peers dial.

The definition of the Workload API is SPIFFE's own (proto/u6g/vendor/spiffe)."""

import asyncio
import contextlib
import ipaddress
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol
from urllib.parse import urlparse

import grpc
from cryptography import x509
from cryptography.hazmat.primitives import serialization

from u6g.vendor.spiffe import workload_pb2, workload_pb2_grpc

logger = logging.getLogger(__name__)

HEADER = ("workload.spiffe.io", "true")
"""The metadata the Workload API requires on every call."""
GRACE_S = 30.0
"""How long a client's channel opened with credentials since rotated stays for the calls begun on it."""


class IdentityUnavailable(RuntimeError):
    """The Workload API gave no SVID: why."""


class SvidRefused(ValueError):
    """An answer of the Workload API that does not hold together: each problem."""


@dataclass(frozen=True)
class Svid:
    """The X.509 SVID the runtime holds, in PEM: its chain, the leaf first, its PKCS#8 key, and the
    authorities it trusts, those of its trust domain and of the federated ones."""

    spiffe_id: str
    chain: bytes
    key: bytes
    bundle: bytes
    expires: datetime
    version: int


def target_of(endpoint: str) -> str:
    """The gRPC target of a SPIFFE_ENDPOINT_SOCKET: unix:///<absolute path> or tcp://<IP address>:<port>, as
    the SPIFFE Workload Endpoint gives them. ValueError for any other."""
    found = urlparse(endpoint)
    if found.scheme == "unix" and found.path.startswith("/") and not found.netloc and not found.query:
        return f"unix://{found.path}"
    if found.scheme == "tcp" and found.hostname and found.port and not found.path.strip("/"):
        try:
            address = ipaddress.ip_address(found.hostname)
        except ValueError as err:
            raise ValueError(
                f"the endpoint {endpoint!r} names a host, the Workload API an IP address"
            ) from err
        host = f"[{address}]" if address.version == 6 else str(address)
        return f"{host}:{found.port}"
    raise ValueError(f"the endpoint {endpoint!r} is neither unix:///<path> nor tcp://<IP address>:<port>")


def ders(data: bytes) -> list[bytes]:
    """The DER values one after another in data, as the Workload API gives chains and bundles."""
    found, at = [], 0
    while at < len(data):
        if data[at] != 0x30 or at + 2 > len(data):
            raise ValueError(f"no DER sequence at byte {at}")
        first = data[at + 1]
        if first < 0x80:
            head, length = 2, first
        else:
            count = first & 0x7F
            if not 0 < count <= 4 or at + 2 + count > len(data):
                raise ValueError(f"a DER length of {count} bytes at byte {at}")
            head, length = 2 + count, int.from_bytes(data[at + 2 : at + 2 + count], "big")
        end = at + head + length
        if end > len(data):
            raise ValueError(f"a DER value cut short at byte {at}")
        found.append(data[at:end])
        at = end
    return found


def _certificates(data: bytes, what: str, problems: list[str]) -> list[x509.Certificate]:
    try:
        found = [x509.load_der_x509_certificate(value) for value in ders(data)]
    except ValueError as err:
        problems.append(f"{what}: {err}")
        return []
    if not found:
        problems.append(f"{what}: no certificate")
    return found


def _pem(certificates: list[x509.Certificate]) -> bytes:
    return b"".join(c.public_bytes(serialization.Encoding.PEM) for c in certificates)


def svid_of(response: workload_pb2.X509SVIDResponse, version: int) -> Svid:
    """The default SVID of an answer of FetchX509SVID, its first; SvidRefused with each problem where it does
    not hold together."""
    if not response.svids:
        raise SvidRefused("the answer holds no SVID")
    given = response.svids[0]
    problems: list[str] = []
    if not given.spiffe_id.startswith("spiffe://"):
        problems.append(f"the SPIFFE ID {given.spiffe_id!r} is no spiffe:// URI")
    chain = _certificates(given.x509_svid, "the chain", problems)
    bundle = _certificates(given.bundle, "the bundle", problems)
    for domain, value in sorted(response.federated_bundles.items()):
        bundle += _certificates(value, f"the bundle of {domain}", problems)
    try:
        key = serialization.load_der_private_key(given.x509_svid_key, password=None)
    except (ValueError, TypeError) as err:  # TypeError: a key that needs a password
        problems.append(f"the key: {err}")
        key = None
    if chain:
        leaf = chain[0]
        try:
            names = leaf.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
            uris = names.get_values_for_type(x509.UniformResourceIdentifier)
        except x509.ExtensionNotFound:
            uris = []
        if [u for u in uris if u.startswith("spiffe://")] != [given.spiffe_id]:
            problems.append(f"the leaf names {uris}, the answer {given.spiffe_id}")
        if key is not None:
            der = serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
            if key.public_key().public_bytes(*der) != leaf.public_key().public_bytes(*der):
                problems.append("the key is not the leaf's")
    if problems or key is None:
        raise SvidRefused("; ".join(problems))
    return Svid(
        spiffe_id=given.spiffe_id,
        chain=_pem(chain),
        key=key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        ),
        bundle=_pem(bundle),
        expires=chain[0].not_valid_after_utc,
        version=version,
    )


class WorkloadIdentity:
    """The runtime's identity from the Workload API at an endpoint (SPIFFE_ENDPOINT_SOCKET): start waits for
    the first SVID, and the stream is followed until stop."""

    def __init__(
        self,
        endpoint: str,
        *,
        retry: tuple[float, float] = (0.05, 2.0),
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        self.target = target_of(endpoint)
        self._retry = retry
        self._wall = wall or (lambda: datetime.now(UTC))
        self._svid: Svid | None = None
        self._taken = asyncio.Event()
        self._stopping = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._served = -1
        self.refused = 0
        """The answers refused for not holding together."""

    @property
    def svid(self) -> Svid | None:
        return self._svid

    @property
    def version(self) -> int:
        """The version of the SVID held; it changes when the SVID does."""
        return self._svid.version if self._svid is not None else 0

    async def start(self, timeout_s: float) -> None:
        """Follows the Workload API and waits for its first SVID; IdentityUnavailable where none comes within
        timeout_s."""
        if self._task is None:
            self._task = asyncio.ensure_future(self._follow())
        try:
            await asyncio.wait_for(self._taken.wait(), timeout_s)
        except TimeoutError as err:
            raise IdentityUnavailable(
                f"no SVID from the Workload API at {self.target} within {timeout_s} s"
            ) from err

    async def stop(self) -> None:
        self._stopping.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task

    def channel_credentials(self) -> grpc.ChannelCredentials:
        """The credentials of a client's channel, with the SVID held."""
        svid = self._held()
        return grpc.ssl_channel_credentials(
            root_certificates=svid.bundle, private_key=svid.key, certificate_chain=svid.chain
        )

    def serve_port(self, server: grpc.aio.Server, address: str) -> int:
        """Adds the flow port to the server: mutual TLS with the SVID held at each new handshake, the peer's
        certificate required."""
        svid = self._held()
        self._served = svid.version
        # gRPC takes None from the fetcher as no change, which its type stubs leave out
        fetch: Any = self._fetch
        credentials = grpc.dynamic_ssl_server_credentials(
            self._configuration(svid), fetch, require_client_authentication=True
        )
        return server.add_secure_port(address, credentials)

    def _held(self) -> Svid:
        if self._svid is None:
            raise IdentityUnavailable(f"no SVID from the Workload API at {self.target} yet")
        return self._svid

    @staticmethod
    def _configuration(svid: Svid) -> grpc.ServerCertificateConfiguration:
        return grpc.ssl_server_certificate_configuration(
            [(svid.key, svid.chain)], root_certificates=svid.bundle
        )

    def _fetch(self) -> grpc.ServerCertificateConfiguration | None:
        """At each handshake of the flow port: the SVID held where it changed since, else None."""
        svid = self._svid
        if svid is None or svid.version == self._served:
            return None
        self._served = svid.version
        return self._configuration(svid)

    def take(self, response: workload_pb2.X509SVIDResponse) -> bool:
        """Holds the default SVID of an answer; False where the answer is refused, the SVID held staying."""
        try:
            svid = svid_of(response, self.version + 1)
        except SvidRefused as err:
            self.refused += 1
            logger.warning("the Workload API's answer is refused, the SVID held stays: %s", err)
            return False
        if svid.expires <= self._wall():
            self.refused += 1
            logger.warning(
                "the Workload API gave an SVID that expired at %s; the SVID held stays", svid.expires
            )
            return False
        self._svid = svid
        self._taken.set()
        logger.info("SVID %s, version %d, until %s", svid.spiffe_id, svid.version, svid.expires)
        return True

    async def _follow(self) -> None:
        delay, ceiling = self._retry
        while not self._stopping.is_set():
            received = False
            channel = grpc.aio.insecure_channel(self.target)
            try:
                stub = workload_pb2_grpc.SpiffeWorkloadAPIStub(channel)
                call = stub.FetchX509SVID(workload_pb2.X509SVIDRequest(), metadata=(HEADER,))
                async for response in call:
                    received = self.take(response) or received
            except grpc.aio.AioRpcError as err:
                logger.warning("the Workload API at %s: %s %s", self.target, err.code().name, err.details())
            finally:
                await channel.close()
            if received:
                delay = self._retry[0]
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), delay)
            delay = min(delay * 2, ceiling)


class Credentials(Protocol):
    """What opens a client's channel: the credentials as they stand, None for a channel without TLS, and a
    version that changes when they do."""

    @property
    def version(self) -> int: ...

    def channel_credentials(self) -> grpc.ChannelCredentials | None: ...


class RotatingChannel(grpc.aio.Channel):
    """A client's channel to a target that opens again with the current credentials once their version
    changed. Each call goes to the channel of the credentials it begins with; a channel left behind closes
    after a grace, which lets the calls begun on it end."""

    def __init__(self, target: str, credentials: Credentials, *, grace_s: float = GRACE_S) -> None:
        self.target = target
        self._credentials = credentials
        self._grace_s = grace_s
        self._channel: grpc.aio.Channel | None = None
        self._version: int | None = None
        self._closing: set[asyncio.Task[None]] = set()
        self.opened = 0
        """The channels opened: one, and one more at each rotation that a call followed."""

    def current(self) -> grpc.aio.Channel:
        version = self._credentials.version
        if self._channel is None or version != self._version:
            left = self._channel
            found = self._credentials.channel_credentials()
            self._channel = (
                grpc.aio.secure_channel(self.target, found)
                if found is not None
                else grpc.aio.insecure_channel(self.target)
            )
            self._version = version
            self.opened += 1
            if left is not None:
                task = asyncio.ensure_future(left.close(self._grace_s))
                self._closing.add(task)
                task.add_done_callback(self._closing.discard)
        return self._channel

    def unary_unary(
        self,
        method: str,
        request_serializer: Any = None,
        response_deserializer: Any = None,
        _registered_method: Any = False,
    ) -> Any:
        return _Following(
            self, "unary_unary", method, request_serializer, response_deserializer, _registered_method
        )

    def unary_stream(
        self,
        method: str,
        request_serializer: Any = None,
        response_deserializer: Any = None,
        _registered_method: Any = False,
    ) -> Any:
        return _Following(
            self, "unary_stream", method, request_serializer, response_deserializer, _registered_method
        )

    def stream_unary(
        self,
        method: str,
        request_serializer: Any = None,
        response_deserializer: Any = None,
        _registered_method: Any = False,
    ) -> Any:
        return _Following(
            self, "stream_unary", method, request_serializer, response_deserializer, _registered_method
        )

    def stream_stream(
        self,
        method: str,
        request_serializer: Any = None,
        response_deserializer: Any = None,
        _registered_method: Any = False,
    ) -> Any:
        return _Following(
            self, "stream_stream", method, request_serializer, response_deserializer, _registered_method
        )

    async def close(self, grace: float | None = None) -> None:
        if self._channel is not None:
            await self._channel.close(grace)
        for task in list(self._closing):
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    def get_state(self, try_to_connect: bool = False) -> grpc.ChannelConnectivity:
        return self.current().get_state(try_to_connect)

    async def wait_for_state_change(self, last_observed_state: grpc.ChannelConnectivity) -> None:
        await self.current().wait_for_state_change(last_observed_state)

    async def channel_ready(self) -> None:
        await self.current().channel_ready()

    async def __aenter__(self) -> "RotatingChannel":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close(None)


class _Following:
    """A stub's method on a RotatingChannel: each call made on the channel current when it begins."""

    def __init__(self, channel: RotatingChannel, kind: str, method: str, *made: Any) -> None:
        self._channel = channel
        self._kind = kind
        self._method = method
        self._made = made

    def __call__(self, request: Any, **kwargs: Any) -> Any:
        serializer, deserializer, registered = self._made
        callable_ = getattr(self._channel.current(), self._kind)(
            self._method,
            request_serializer=serializer,
            response_deserializer=deserializer,
            _registered_method=registered,
        )
        return callable_(request, **kwargs)


def channel_of(target: str, credentials: Credentials | grpc.ChannelCredentials | None) -> grpc.aio.Channel:
    """A client's channel: one that follows the rotation of an identity's credentials, or one with credentials
    that stand, or one without TLS."""
    if credentials is None:
        return grpc.aio.insecure_channel(target)
    if isinstance(credentials, grpc.ChannelCredentials):
        return grpc.aio.secure_channel(target, credentials)
    return RotatingChannel(target, credentials)


def peer_of(context: "grpc.aio.ServicerContext[Any, Any]") -> str | None:
    """The SPIFFE ID of the peer of a call that mutual TLS authenticated; None for a call without it."""
    found = next(iter(context.auth_context().get("peer_spiffe_id") or ()), None)
    return bytes(found).decode() if found is not None else None


__all__ = [
    "GRACE_S",
    "HEADER",
    "Credentials",
    "IdentityUnavailable",
    "RotatingChannel",
    "Svid",
    "SvidRefused",
    "WorkloadIdentity",
    "channel_of",
    "ders",
    "peer_of",
    "svid_of",
    "target_of",
]
