"""The runtimes' registration entries in the SPIRE server of the domain's trust domain, through its entry
service (SPIRE's Server API; specification Section 22; the owner's decision of 2026-12-13).

The realization registers each capability's runtime: its SPIFFE ID, the selectors of its pod's namespace,
service account and container, and the DNS names its peers dial, under the parent the site names (the node
alias or the agents' node identity its SPIRE deployment uses). The generations of an instance share the
SPIFFE ID of each capability, each with an entry of its own, as each names its own service account, and a
generation's termination removes its entry alone.

- register: BatchCreateEntry with one entry. SPIRE answers ALREADY_EXISTS with the entry it holds where one
  has the same SPIFFE ID, parent and selectors, so a realization run again finds the entry it created; any
  other status refuses the registration with SPIRE's code and message.
- remove: ListEntries by the SPIFFE ID and exactly the selectors given, page after page, then
  BatchDeleteEntry of every entry found; an entry gone meanwhile (NOT_FOUND) is no error, any other status
  refuses the removal.

The server is reached at the target the site configures: its admin socket (unix:///<path>), where SPIRE
authorizes every local caller, or its address over mutual TLS with the agent host's files, read at each call
so that renewed ones serve, the agent host's SPIFFE ID then one of the server's admin identities. gRPC checks
the server's certificate against the host name it dials, so a server reached over TCP names that host in its
certificate."""

from collections.abc import Sequence
from urllib.parse import urlparse

import grpc
import grpc.aio
from u6g.generated.agenthost.agenthost_config_schema import AgentHostTls
from u6g.vendor.spire.api.server.entry.v1 import entry_pb2, entry_pb2_grpc
from u6g.vendor.spire.api.types import entry_pb2 as types
from u6g.vendor.spire.api.types import selector_pb2, spiffeid_pb2

from u6g_agenthost import tls

OK, NOT_FOUND, ALREADY_EXISTS = 0, 5, 6
"""The codes of google.rpc.Code SPIRE's results carry."""
PAGE = 100
"""The entries asked for in one page of ListEntries."""
CALL_S = 10.0
"""How long one call to the server may take."""


class IdentityRefused(Exception):
    """A registration entry the SPIRE server did not create or remove, with its reason."""


def spiffe_id_of(text: str) -> spiffeid_pb2.SPIFFEID:
    """A SPIFFE ID as SPIRE's API carries it: the trust domain and the path. ValueError for another form."""
    found = urlparse(text)
    if found.scheme != "spiffe" or not found.netloc or found.query or found.fragment or ":" in found.netloc:
        raise ValueError(f"{text!r} is no SPIFFE ID")
    return spiffeid_pb2.SPIFFEID(trust_domain=found.netloc, path=found.path)


def selector_of(text: str) -> selector_pb2.Selector:
    """A selector type:value, as k8s:ns:u6g-agents, in SPIRE's form. ValueError for one without both parts."""
    kind, _, value = text.partition(":")
    if not kind or not value:
        raise ValueError(f"{text!r} is no selector of the form <type>:<value>")
    return selector_pb2.Selector(type=kind, value=value)


def check_target(target: str, files: AgentHostTls | None) -> None:
    """ValueError where the target and the files do not go together: the admin socket takes none, an address
    the agent host's."""
    local = target.startswith("unix://")
    if local and files is not None:
        raise ValueError(f"the SPIRE server's admin socket {target} takes no TLS files")
    if not local and files is None:
        raise ValueError(f"the SPIRE server at {target} takes the agent host's TLS files")


def channel_to(target: str, files: AgentHostTls | None) -> grpc.aio.Channel:
    """A channel to the SPIRE server: its admin socket without TLS, or its address over mutual TLS with the
    agent host's files, read now. ValueError where the target and the files do not go together,
    ConnectionError where the files cannot be read."""
    check_target(target, files)
    if files is None:
        return grpc.aio.insecure_channel(target)
    try:
        certificate, key, ca = tls.read(files)
    except tls.TlsRefused as err:
        raise ConnectionError(f"the agent host's TLS files: {err}") from err
    return grpc.aio.secure_channel(target, grpc.ssl_channel_credentials(ca, key, certificate))


class SpireIdentities:
    """The Identities port over the entry service of the SPIRE server at the target (u6g_agenthost.ports)."""

    def __init__(self, target: str, parent_id: str, files: AgentHostTls | None) -> None:
        check_target(target, files)
        self.target = target
        self.parent = spiffe_id_of(parent_id)
        self.files = files

    async def register(self, spiffe_id: str, selectors: Sequence[str], dns_names: Sequence[str]) -> str:
        entry = types.Entry(
            spiffe_id=spiffe_id_of(spiffe_id),
            parent_id=self.parent,
            selectors=[selector_of(s) for s in selectors],
            dns_names=list(dns_names),
        )
        async with channel_to(self.target, self.files) as channel:
            stub = entry_pb2_grpc.EntryStub(channel)
            answer = await stub.BatchCreateEntry(
                entry_pb2.BatchCreateEntryRequest(entries=[entry]), timeout=CALL_S
            )
        (result,) = answer.results
        if result.status.code in (OK, ALREADY_EXISTS) and result.entry.id:
            return str(result.entry.id)
        status = result.status
        raise IdentityRefused(
            f"the SPIRE server did not register {spiffe_id}: code {status.code} {status.message}"
        )

    async def remove(self, spiffe_id: str, selectors: Sequence[str]) -> None:
        wanted = spiffe_id_of(spiffe_id)
        exactly = selector_pb2.SelectorMatch(
            selectors=[selector_of(s) for s in selectors], match=selector_pb2.SelectorMatch.MATCH_EXACT
        )
        async with channel_to(self.target, self.files) as channel:
            stub = entry_pb2_grpc.EntryStub(channel)
            ids: list[str] = []
            token = ""
            while True:
                page = await stub.ListEntries(
                    entry_pb2.ListEntriesRequest(
                        filter=entry_pb2.ListEntriesRequest.Filter(by_spiffe_id=wanted, by_selectors=exactly),
                        page_size=PAGE,
                        page_token=token,
                    ),
                    timeout=CALL_S,
                )
                ids += [e.id for e in page.entries]
                token = page.next_page_token
                if not token:
                    break
            if not ids:
                return
            answer = await stub.BatchDeleteEntry(entry_pb2.BatchDeleteEntryRequest(ids=ids), timeout=CALL_S)
        refused = [r for r in answer.results if r.status.code not in (OK, NOT_FOUND)]
        if refused:
            reasons = "; ".join(f"{r.id}: code {r.status.code} {r.status.message}" for r in refused)
            raise IdentityRefused(f"the SPIRE server did not remove the entries of {spiffe_id}: {reasons}")
