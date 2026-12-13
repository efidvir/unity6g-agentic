"""Item 1.10, the runtime's identity from the SPIFFE Workload API (u6g.identity; specification Annex B and
Section 22.2).

- The endpoint: unix:///<path> and tcp://<IP address>:<port> taken, any other form refused.
- An answer of FetchX509SVID read as its default SVID in PEM, and refused with each problem where it does
  not hold together: no SVID, a SPIFFE ID of another form or other than the leaf's, a chain, a bundle or a
  key that cannot be read, a key other than the leaf's.
- The client: the first SVID within the time given, with the header the Workload API requires; an answer
  refused or expired leaving the SVID held; each SVID taken a version of its own; the stream followed again
  after its loss; no SVID within the time given reported.
- Mutual TLS with the SVIDs: the flow port takes a client with an SVID of its trust domain and reads its
  SPIFFE ID, and refuses one of another trust domain; a client's channel opens again with the rotated SVID,
  the server seeing the new one; the flow port serves its rotated SVID at the next handshake."""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import grpc
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from u6g.identity import (
    HEADER,
    IdentityUnavailable,
    RotatingChannel,
    SvidRefused,
    WorkloadIdentity,
    channel_of,
    ders,
    svid_of,
    target_of,
)
from u6g.vendor.spiffe import workload_pb2, workload_pb2_grpc

NOW = datetime.now(UTC)
DOMAIN = "example.org"
RUNTIME = "spiffe://example.org/ns/u6g-agents/sa/agent-0042/c/ae"
PEER = "spiffe://example.org/ns/u6g-agents/sa/agent-0042/c/ms"


class Authority:
    """A trust domain's authority, which issues SVIDs."""

    def __init__(self, domain: str = DOMAIN) -> None:
        self.key = ec.generate_private_key(ec.SECP256R1())
        name = x509.Name(
            [
                x509.NameAttribute(NameOID.ORGANIZATION_NAME, "SPIFFE"),
                x509.NameAttribute(NameOID.COMMON_NAME, f"{domain} authority"),
            ]
        )
        self.certificate = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(self.key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(NOW - timedelta(hours=1))
            .not_valid_after(NOW + timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=False,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=True,
                    crl_sign=True,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(
                x509.SubjectAlternativeName([x509.UniformResourceIdentifier(f"spiffe://{domain}")]),
                critical=False,
            )
            .sign(self.key, hashes.SHA256())
        )

    def issue(
        self, spiffe_id: str, *, until: datetime | None = None, names: tuple[str, ...] = ("localhost",)
    ) -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate]:
        key = ec.generate_private_key(ec.SECP256R1())
        alternative: list[x509.GeneralName] = [x509.UniformResourceIdentifier(spiffe_id)]
        alternative += [x509.DNSName(n) for n in names]
        certificate = (
            x509.CertificateBuilder()
            .subject_name(
                x509.Name(
                    [
                        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "SPIRE"),
                        x509.NameAttribute(NameOID.SERIAL_NUMBER, str(x509.random_serial_number())),
                    ]
                )
            )
            .issuer_name(self.certificate.subject)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(NOW - timedelta(minutes=5))
            .not_valid_after(until or NOW + timedelta(hours=1))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH]),
                critical=False,
            )
            .add_extension(x509.SubjectAlternativeName(alternative), critical=False)
            .sign(self.key, hashes.SHA256())
        )
        return key, certificate

    def answer(
        self, spiffe_id: str, *, until: datetime | None = None, federated: dict[str, bytes] | None = None
    ) -> workload_pb2.X509SVIDResponse:
        key, certificate = self.issue(spiffe_id, until=until)
        return workload_pb2.X509SVIDResponse(
            svids=[
                workload_pb2.X509SVID(
                    spiffe_id=spiffe_id,
                    x509_svid=certificate.public_bytes(serialization.Encoding.DER),
                    x509_svid_key=key.private_bytes(
                        serialization.Encoding.DER,
                        serialization.PrivateFormat.PKCS8,
                        serialization.NoEncryption(),
                    ),
                    bundle=self.certificate.public_bytes(serialization.Encoding.DER),
                )
            ],
            federated_bundles=federated or {},
        )


class WorkloadStandin(workload_pb2_grpc.SpiffeWorkloadAPIServicer):
    """The node's agent: FetchX509SVID streams the answers put in its queue, a None ending the stream."""

    def __init__(self) -> None:
        self.answers: asyncio.Queue[workload_pb2.X509SVIDResponse | None] = asyncio.Queue()
        self.calls = 0

    async def FetchX509SVID(
        self, request: workload_pb2.X509SVIDRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> AsyncIterator[workload_pb2.X509SVIDResponse]:
        self.calls += 1
        if dict(context.invocation_metadata() or ()).get(HEADER[0]) != HEADER[1]:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "security header missing from request")
        while True:
            answer = await self.answers.get()
            if answer is None:
                return
            yield answer


async def agent(socket: Path, standin: WorkloadStandin) -> grpc.aio.Server:
    server = grpc.aio.server()
    workload_pb2_grpc.add_SpiffeWorkloadAPIServicer_to_server(standin, server)
    server.add_insecure_port(f"unix://{socket}")
    await server.start()
    return server


class Echo(workload_pb2_grpc.SpiffeWorkloadAPIServicer):
    """A flow port for the tests: FetchJWTSVID answers the SPIFFE ID of the peer's certificate."""

    async def FetchJWTSVID(
        self, request: workload_pb2.JWTSVIDRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> workload_pb2.JWTSVIDResponse:
        found = next(iter(context.auth_context().get("peer_spiffe_id") or [b""]))
        certificate = next(iter(context.auth_context().get("x509_pem_cert") or [b""]))
        return workload_pb2.JWTSVIDResponse(
            svids=[workload_pb2.JWTSVID(spiffe_id=found.decode(), svid=certificate.decode())]
        )


async def until(condition: Any, within: float = 5.0) -> None:
    for _ in range(int(within / 0.01)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the condition did not hold in time")


# The endpoint


def test_the_endpoint_is_a_unix_socket_or_an_ip_address_and_port() -> None:
    assert target_of("unix:///run/spire/sockets/agent.sock") == "unix:///run/spire/sockets/agent.sock"
    assert target_of("unix:/run/spire/agent.sock") == "unix:///run/spire/agent.sock"
    assert target_of("tcp://127.0.0.1:8081") == "127.0.0.1:8081"
    assert target_of("tcp://[::1]:8081") == "[::1]:8081"
    for endpoint, problem in (
        ("tcp://spire-agent:8081", "names a host"),
        ("unix:agent.sock", "neither"),
        ("unix://host/run/agent.sock", "neither"),
        ("tcp://127.0.0.1", "neither"),
        ("http://127.0.0.1:8081", "neither"),
        ("/run/spire/agent.sock", "neither"),
    ):
        with pytest.raises(ValueError, match=problem):
            target_of(endpoint)


# An answer


def test_an_answer_is_read_as_its_default_svid_in_pem() -> None:
    domain, other = Authority(), Authority("other.org")
    answer = domain.answer(
        RUNTIME, federated={"spiffe://other.org": other.certificate.public_bytes(serialization.Encoding.DER)}
    )
    second = domain.answer(PEER).svids[0]
    answer.svids.append(second)
    svid = svid_of(answer, 3)
    assert (svid.spiffe_id, svid.version) == (RUNTIME, 3)
    chain = x509.load_pem_x509_certificates(svid.chain)
    assert [c.public_bytes(serialization.Encoding.DER) for c in chain] == ders(answer.svids[0].x509_svid)
    authorities = x509.load_pem_x509_certificates(svid.bundle)
    assert authorities == [domain.certificate, other.certificate]
    key = serialization.load_pem_private_key(svid.key, password=None)
    der = serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    assert key.public_key().public_bytes(*der) == chain[0].public_key().public_bytes(*der)
    assert svid.expires == chain[0].not_valid_after_utc


def test_values_one_after_another_are_split_and_a_value_cut_short_refused() -> None:
    domain = Authority()
    _, first = domain.issue(RUNTIME)
    data = b"".join(c.public_bytes(serialization.Encoding.DER) for c in (first, domain.certificate))
    assert [x509.load_der_x509_certificate(v) for v in ders(data)] == [first, domain.certificate]
    assert ders(b"\x30\x03abc\x30\x00") == [b"\x30\x03abc", b"\x30\x00"]
    for broken, problem in (
        (data[:-1], "cut short"),
        (b"\x31\x00", "no DER sequence"),
        (b"\x30", "no DER sequence"),
        (b"\x30\x80", "a DER length of 0 bytes"),
        (b"\x30\x85\x01\x02\x03\x04\x05", "a DER length of 5 bytes"),
    ):
        with pytest.raises(ValueError, match=problem):
            ders(broken)


def refused(answer: workload_pb2.X509SVIDResponse) -> str:
    with pytest.raises(SvidRefused) as raised:
        svid_of(answer, 1)
    return str(raised.value)


def test_an_answer_that_does_not_hold_together_is_refused_with_each_problem() -> None:
    domain = Authority()
    assert refused(workload_pb2.X509SVIDResponse()) == "the answer holds no SVID"
    answer = domain.answer(RUNTIME)
    answer.svids[0].spiffe_id = "example.org/ns/u6g-agents"
    found = refused(answer)
    assert "is no spiffe:// URI" in found and "the leaf names ['spiffe://" in found
    answer = domain.answer(RUNTIME)
    answer.svids[0].spiffe_id = PEER
    assert refused(answer) == f"the leaf names ['{RUNTIME}'], the answer {PEER}"
    answer = domain.answer(RUNTIME)
    answer.svids[0].x509_svid = b"\x30\x03abc"
    assert refused(answer).startswith("the chain: ")
    answer = domain.answer(RUNTIME)
    answer.svids[0].bundle = b""
    assert refused(answer) == "the bundle: no certificate"
    answer = domain.answer(RUNTIME, federated={"spiffe://other.org": b"\x31\x00"})
    assert refused(answer) == "the bundle of spiffe://other.org: no DER sequence at byte 0"
    answer = domain.answer(RUNTIME)
    answer.svids[0].x509_svid_key = b"\x30\x00"
    assert refused(answer).startswith("the key: ")
    answer = domain.answer(RUNTIME)
    answer.svids[0].x509_svid_key = domain.answer(RUNTIME).svids[0].x509_svid_key
    assert refused(answer) == "the key is not the leaf's"


# The client


def test_the_client_takes_the_first_svid_with_the_header_and_follows_each_new_one(tmp_path: Path) -> None:
    async def scenario() -> None:
        standin, domain = WorkloadStandin(), Authority()  # type: ignore[abstract]
        server = await agent(tmp_path / "agent.sock", standin)
        identity = WorkloadIdentity(f"unix://{tmp_path / 'agent.sock'}", retry=(0.01, 0.05))
        try:
            with pytest.raises(IdentityUnavailable, match="no SVID from the Workload API"):
                identity.channel_credentials()
            assert identity.version == 0
            await standin.answers.put(domain.answer(RUNTIME))
            await identity.start(5)
            assert identity.svid is not None and identity.svid.spiffe_id == RUNTIME and identity.version == 1
            first = identity.svid
            broken = domain.answer(RUNTIME)
            broken.svids[0].spiffe_id = PEER
            await standin.answers.put(broken)
            await standin.answers.put(domain.answer(RUNTIME, until=NOW - timedelta(seconds=1)))
            await until(lambda: identity.refused == 2)
            assert identity.svid is first
            await standin.answers.put(domain.answer(RUNTIME))
            await until(lambda: identity.version == 2)
            assert identity.svid is not first and identity.svid.version == 2
            await standin.answers.put(None)  # the stream ends; the client asks again
            await until(lambda: standin.calls == 2)
            await standin.answers.put(domain.answer(PEER))
            await until(lambda: identity.version == 3)
            assert identity.svid.spiffe_id == PEER
        finally:
            await identity.stop()
            await server.stop(None)

    asyncio.run(scenario())


def test_without_an_svid_in_time_the_identity_is_unavailable(tmp_path: Path) -> None:
    async def scenario() -> None:
        identity = WorkloadIdentity(f"unix://{tmp_path / 'none.sock'}", retry=(0.01, 0.05))
        try:
            with pytest.raises(IdentityUnavailable, match=r"within 0\.2 s"):
                await identity.start(0.2)
        finally:
            await identity.stop()
        standin = WorkloadStandin()  # type: ignore[abstract]
        server = await agent(tmp_path / "agent.sock", standin)
        bare = grpc.aio.insecure_channel(f"unix://{tmp_path / 'agent.sock'}")
        try:  # the stand-in refuses a call without the header, as the Workload API does
            call = workload_pb2_grpc.SpiffeWorkloadAPIStub(bare).FetchX509SVID(workload_pb2.X509SVIDRequest())
            with pytest.raises(grpc.aio.AioRpcError) as raised:
                await call.read()
            assert raised.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        finally:
            await bare.close()
            await server.stop(None)

    asyncio.run(scenario())


# Mutual TLS


def test_the_flow_port_and_a_client_hold_mutual_tls_with_their_svids_and_follow_rotation(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        domain = Authority()
        server_side, client_side = WorkloadStandin(), WorkloadStandin()  # type: ignore[abstract]
        agents = [
            await agent(tmp_path / "server.sock", server_side),
            await agent(tmp_path / "client.sock", client_side),
        ]
        serving = WorkloadIdentity(f"unix://{tmp_path / 'server.sock'}", retry=(0.01, 0.05))
        calling = WorkloadIdentity(f"unix://{tmp_path / 'client.sock'}", retry=(0.01, 0.05))
        await server_side.answers.put(domain.answer(PEER))
        await client_side.answers.put(domain.answer(RUNTIME))
        await serving.start(5)
        await calling.start(5)
        port = grpc.aio.server()
        workload_pb2_grpc.add_SpiffeWorkloadAPIServicer_to_server(Echo(), port)  # type: ignore[abstract]
        bound = serving.serve_port(port, "localhost:0")
        await port.start()
        channel = channel_of(f"localhost:{bound}", calling)
        assert isinstance(channel, RotatingChannel)
        stub = workload_pb2_grpc.SpiffeWorkloadAPIStub(channel)
        try:
            seen = await stub.FetchJWTSVID(workload_pb2.JWTSVIDRequest(), timeout=5)
            assert seen.svids[0].spiffe_id == RUNTIME and channel.opened == 1
            first = seen.svids[0].svid
            again = await stub.FetchJWTSVID(workload_pb2.JWTSVIDRequest(), timeout=5)
            assert again.svids[0].svid == first and channel.opened == 1  # the same SVID: the same channel
            await client_side.answers.put(domain.answer(RUNTIME))
            await until(lambda: calling.version == 2)
            seen = await stub.FetchJWTSVID(workload_pb2.JWTSVIDRequest(), timeout=5)
            assert seen.svids[0].spiffe_id == RUNTIME and channel.opened == 2
            assert seen.svids[0].svid != first  # the server sees the rotated certificate
            assert serving._fetch() is None  # the flow port serves the SVID it holds
            await server_side.answers.put(domain.answer(PEER))
            await until(lambda: serving.version == 2)
            fetched = serving._fetch()
            assert fetched is not None and serving._fetch() is None
            await client_side.answers.put(domain.answer(RUNTIME))
            await until(lambda: calling.version == 3)
            seen = await stub.FetchJWTSVID(workload_pb2.JWTSVIDRequest(), timeout=5)
            assert seen.svids[0].spiffe_id == RUNTIME and channel.opened == 3
            stranger = Authority()  # a client of another trust domain is refused at the handshake
            other = WorkloadStandin()  # type: ignore[abstract]
            agents.append(await agent(tmp_path / "other.sock", other))
            outsider = WorkloadIdentity(f"unix://{tmp_path / 'other.sock'}", retry=(0.01, 0.05))
            await other.answers.put(stranger.answer(RUNTIME))
            await outsider.start(5)
            async with channel_of(f"localhost:{bound}", outsider) as refused:
                with pytest.raises(grpc.aio.AioRpcError) as raised:
                    await workload_pb2_grpc.SpiffeWorkloadAPIStub(refused).FetchJWTSVID(
                        workload_pb2.JWTSVIDRequest(), timeout=2
                    )
                assert raised.value.code() == grpc.StatusCode.UNAVAILABLE
            await outsider.stop()
        finally:
            await channel.close()
            await port.stop(None)
            for identity in (serving, calling):
                await identity.stop()
            for each in agents:
                with contextlib.suppress(Exception):
                    await each.stop(None)

    asyncio.run(scenario())


def test_a_channel_without_an_identity_is_plain_or_of_the_credentials_given() -> None:
    async def scenario() -> None:
        plain = channel_of("localhost:1", None)
        fixed = channel_of("localhost:1", grpc.ssl_channel_credentials())
        assert not isinstance(plain, RotatingChannel) and not isinstance(fixed, RotatingChannel)
        await plain.close()
        await fixed.close()

    asyncio.run(scenario())
