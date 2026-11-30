"""The runtime's side of the logic service (guide Sections 3.1 and 3.3, Annex F.1).

The contributed logic serves LogicService on a Unix domain socket of the volume the two containers share; the
runtime alone calls it. Each capability calls one method of the service, always with a deadline, and the
activation gate compares the build the logic describes with the one the descriptor pins."""

from dataclasses import dataclass
from typing import Any, Protocol

import grpc
import grpc.aio
from google.protobuf.message import Message

from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2, logic_pb2_grpc
from u6g.runtime.digest import canonical_digest

LOGIC_SOCKET = "/run/u6g/logic.sock"

CAPABILITY_METHOD: dict[str, str] = {"ms": "Collect", "ae": "Analyze", "de": "Decide", "act": "Translate"}
"""The method of the logic service each capability calls."""


class LogicError(Exception):
    """The logic failed: an error status, a broken connection, or an answer outside its contract."""


class DeadlineExceeded(LogicError):
    """The logic did not answer within the deadline; the runtime has stopped waiting ([FW] 3.7.3)."""


class Logic(Protocol):
    """What the pipeline needs from the logic: one call per cycle and the identity of its build."""

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message: ...

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse: ...


class LogicClient:
    """LogicService over the shared socket, with the deadline of every call carried as a gRPC deadline."""

    def __init__(self, socket_path: str = LOGIC_SOCKET) -> None:
        self._channel = grpc.aio.insecure_channel(f"unix://{socket_path}")
        self._stub = logic_pb2_grpc.LogicServiceStub(self._channel)

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        method = getattr(self._stub, CAPABILITY_METHOD[capability])
        return await self._call(method, request, deadline)

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        answer = await self._call(self._stub.Describe, logic_pb2.DescribeRequest(), deadline)
        if not isinstance(answer, logic_pb2.DescribeResponse):
            raise LogicError("Describe answered with another message")
        return answer

    async def close(self) -> None:
        await self._channel.close()

    @staticmethod
    async def _call(method: Any, request: Message, deadline: float) -> Message:
        """One call with the deadline in seconds, which gRPC carries to the logic as the call's deadline."""
        try:
            answer = await method(request, timeout=deadline)
        except grpc.aio.AioRpcError as err:
            if err.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise DeadlineExceeded(f"no answer within {deadline:.3f} s") from err
            raise LogicError(f"{err.code().name}: {err.details()}") from err
        except TimeoutError as err:
            raise DeadlineExceeded(f"no answer within {deadline:.3f} s") from err
        if not isinstance(answer, Message):
            raise LogicError("the answer is not a message of the logic service")
        return answer


@dataclass(frozen=True)
class BuildCheck:
    """The comparison of the logic's own description with what the descriptor pins (guide Section 10.5)."""

    passed: bool
    mismatches: tuple[str, ...]
    answer: logic_pb2.DescribeResponse


def check_build(answer: logic_pb2.DescribeResponse, config: RuntimeConfig) -> BuildCheck:
    """Compare the image and the parameter block the logic loaded with those of the admitted descriptor.

    The image digest must equal the one the descriptor pins, and the digest of the parameter block the logic
    loaded must equal the digest of the block the runtime passes to it. Any difference fails the gate."""
    mismatches: list[str] = []
    pinned_image = str(config.logic.image)
    if answer.image_digest != pinned_image:
        mismatches.append(f"image {answer.image_digest or '(none)'}, the descriptor pins {pinned_image}")
    expected_parameters = canonical_digest(config.descriptor.parameters)
    if answer.parameters_digest != expected_parameters:
        found = answer.parameters_digest or "(none)"
        mismatches.append(f"parameters {found}, the descriptor's block is {expected_parameters}")
    return BuildCheck(passed=not mismatches, mismatches=tuple(mismatches), answer=answer)
