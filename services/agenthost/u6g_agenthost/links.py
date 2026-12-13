"""The agent host's links (specification Section 14.3; [FW] 8.1.2): what each kind of binding achieves at the
site, by the platform's own measurements the configuration gives, and the probe of an opened binding over the
flow port of the runtime at its calling end.

That runtime sends one message over the binding, a subscription asking for one or an intent marked as one, and
answers whether it arrived and validated within the deadline, with the time from its sending to its arrival
(FlowService.Probe; u6g.binding.flows). It answers the probe pending while it holds no realization of the
version the probe names, or while the binding's serving end does not answer yet; the agent host then asks
again, as it does while the runtime itself does not answer, its pod still starting, until the probe's time
runs out. Any other answer settles the probe: its latency where the message arrived, ProbeFailed with the
runtime's reason otherwise."""

import asyncio
from collections.abc import Callable, Mapping

import grpc
import grpc.aio
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.errors import reason_of
from u6g.generated.agenthost.agenthost_config_schema import AgentHostTls
from u6g.names import InstanceName

from u6g_agenthost.gate import flow_channel
from u6g_agenthost.ports import Achievable, Probe, ProbeFailed

AGAIN_S = 0.2
"""How long the agent host waits before it asks a runtime again."""
MARGIN_S = 0.5
"""What a call of Probe is given beyond the probe's deadline, for the runtime's answer to come back."""


class FlowLinks:
    """The site's measurements of each kind of binding, and the probes over the runtimes' flow ports, over
    mutual TLS with the agent host's files where given, read at each call so that renewed ones serve."""

    def __init__(
        self,
        achievable: Mapping[str, Achievable],
        address: Callable[[InstanceName, str], str],
        files: AgentHostTls | None,
        *,
        again_s: float = AGAIN_S,
    ) -> None:
        self.table = dict(achievable)
        self.address = address
        self.files = files
        self.again_s = again_s

    def achievable(self, kind: str) -> Achievable | None:
        return self.table.get(kind)

    async def probe(self, probe: Probe, within: float) -> float:
        loop = asyncio.get_running_loop()
        end = loop.time() + within
        runtime = f"the {probe.caller} runtime of {probe.instance}"
        last = "no answer"
        while (left := end - loop.time()) > 0:
            request = binding_pb2.ProbeRequest(
                instance=str(probe.instance),
                generation=probe.generation,
                binding=probe.binding,
                version=probe.version,
            )
            request.deadline.FromNanoseconds(int(left * 1e9))
            try:
                answer = await self._call(probe, request, within=left + MARGIN_S)
            except grpc.aio.AioRpcError as err:
                last = " ".join(p for p in (err.code().name, reason_of(err), err.details()) if p)
                if err.code() != grpc.StatusCode.UNAVAILABLE:
                    raise ProbeFailed(f"{runtime}: {last}") from err
            else:
                if answer.arrived:
                    return float(answer.latency.ToNanoseconds()) / 1e9
                if not answer.pending:
                    raise ProbeFailed(f"{runtime}: {answer.detail}")
                last = answer.detail
            await asyncio.sleep(min(self.again_s, max(end - loop.time(), 0.0)))
        raise ProbeFailed(f"{runtime} gave no probe within {within:g} s: {last}")

    async def _call(
        self, probe: Probe, request: binding_pb2.ProbeRequest, *, within: float
    ) -> binding_pb2.ProbeResult:
        try:
            channel = flow_channel(self.address(probe.instance, probe.caller), self.files)
        except ConnectionError as err:
            raise ProbeFailed(str(err)) from err
        async with channel:
            stub = binding_pb2_grpc.FlowServiceStub(channel)
            answer: binding_pb2.ProbeResult = await stub.Probe(request, timeout=within)
        return answer
