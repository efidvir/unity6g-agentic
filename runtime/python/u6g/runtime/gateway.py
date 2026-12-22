"""The runtime's gateway (specification Annex A.2; decision of 2026-12-13): RuntimeGateway on the gateway
socket of the pod's shared volume (U6G_GATEWAY_SOCKET), the logic's only route out of its container.

GetFeatures reads the values of the feature set the descriptor pins from the admitting AI/ML domain's feature
store, through the Analytics Engine's feature gateway (u6g.ae.features), within the call's deadline, else
within the store's refresh: a value for each feature and entity the store holds, its event time left out. A
request for another feature service is refused with PERMISSION_DENIED, one that names no entity with
INVALID_ARGUMENT, and a capability that reads no feature set, or has no feature gateway, answers
UNIMPLEMENTED; a store that does not answer gives UNAVAILABLE.

Infer posts the logic's request of the Open Inference Protocol to the pinned version of a model the AI/ML
domain serves outside the logic, through the Analytics Engine's model gateway (u6g.ae.models), within the
call's deadline, and answers the endpoint's response with the pinned version's digest and the time it took. A
hook the descriptor pins no served model for is refused with PERMISSION_DENIED, a call without its deadline
with INVALID_ARGUMENT, a response of another version or digest with FAILED_PRECONDITION, and a serving that
does not answer gives UNAVAILABLE; a capability without served models, and a language model's generate,
answer UNIMPLEMENTED. The source and tool gateways and the logic's own key space answer UNIMPLEMENTED until
their items."""

from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any, NoReturn

import grpc
import grpc.aio
from google.protobuf import json_format, struct_pb2

from u6g.ae.features import FeatureReads, FeaturesRefused
from u6g.ae.models import ModelsRefused, PinRefused, ServedModels
from u6g.logic.v1 import logic_pb2, logic_pb2_grpc


async def _end(context: Any, code: grpc.StatusCode, message: str) -> NoReturn:
    await context.abort(code, message)
    raise RuntimeError(message)


def value_of(value: Any) -> struct_pb2.Value:
    """A feature's value as a google.protobuf.Value."""
    found = struct_pb2.Value()
    json_format.ParseDict(value, found)
    return found


class RuntimeGatewayServicer(logic_pb2_grpc.RuntimeGatewayServicer):
    """The gateways the runtime serves its logic; features where the capability reads a feature set."""

    def __init__(
        self,
        features: FeatureReads | None,
        service: str | None,
        within_s: float,
        *,
        models: ServedModels | None = None,
    ) -> None:
        self.features = features
        self.service = service
        self.within_s = within_s
        self.models = models

    async def GetFeatures(self, request: logic_pb2.FeatureRequest, context: Any) -> logic_pb2.FeatureResponse:
        if self.service is None:
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the capability reads no feature set")
        if self.features is None:
            message = f"the site gives the runtime no feature gateway for the feature set {self.service}"
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, message)
        if request.feature_service != self.service:
            message = f"the descriptor pins the feature set {self.service}, not {request.feature_service}"
            await _end(context, grpc.StatusCode.PERMISSION_DENIED, message)
        if not request.entities:
            await _end(context, grpc.StatusCode.INVALID_ARGUMENT, "the request names no entity")
        left = context.time_remaining()
        try:
            found = await self.features.online(
                self.service, list(request.entities), left if left is not None else self.within_s
            )
        except FeaturesRefused as err:
            await _end(context, grpc.StatusCode.UNAVAILABLE, f"the feature store: {err}")
        response = logic_pb2.FeatureResponse()
        for entity in request.entities:
            for feature, value in sorted(found.get(entity, {}).items()):
                response.values.append(
                    logic_pb2.FeatureValue(feature=feature, entity=entity, value=value_of(value))
                )
        return response

    async def ReadSource(
        self, request: logic_pb2.SourceQuery, context: Any
    ) -> AsyncIterator[logic_pb2.RawBatch]:
        await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the runtime's source gateway follows")
        yield logic_pb2.RawBatch()

    async def Infer(self, request: logic_pb2.InferRequest, context: Any) -> logic_pb2.InferResponse:
        if self.models is None:
            await _end(
                context, grpc.StatusCode.UNIMPLEMENTED, "the capability calls no model outside its logic"
            )
        if request.WhichOneof("input") != "tensors":
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the gateway of language models follows")
        if request.hook not in self.models.served:
            message = f"the descriptor pins no model {request.hook} served outside the logic"
            await _end(context, grpc.StatusCode.PERMISSION_DENIED, message)
        left = context.time_remaining()
        if left is None:
            await _end(context, grpc.StatusCode.INVALID_ARGUMENT, "an inference call carries its deadline")
        try:
            found = await self.models.infer(request.hook, request.tensors, left)
        except PinRefused as err:
            await _end(context, grpc.StatusCode.FAILED_PRECONDITION, str(err))
        except ModelsRefused as err:
            await _end(context, grpc.StatusCode.UNAVAILABLE, f"the model serving: {err}")
        response = logic_pb2.InferResponse(tensors=found.body, model_digest=found.digest)
        response.latency.FromTimedelta(timedelta(seconds=found.latency_s))
        return response

    async def ListTools(
        self, request: logic_pb2.ListToolsRequest, context: Any
    ) -> logic_pb2.ListToolsResponse:
        await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the runtime's tool gateway follows")

    async def CallTool(self, request: logic_pb2.ToolCall, context: Any) -> logic_pb2.ToolResult:
        await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the runtime's tool gateway follows")

    async def GetState(self, request: logic_pb2.StateKey, context: Any) -> logic_pb2.StateValue:
        await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the logic's own key space follows")

    async def PutState(self, request: logic_pb2.StateEntry, context: Any) -> logic_pb2.StateAck:
        await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the logic's own key space follows")


async def serve_gateway(servicer: RuntimeGatewayServicer, socket: str) -> grpc.aio.Server:
    """The gateway served on its socket, started; RuntimeError or OSError where the socket cannot be
    served."""
    server = grpc.aio.server()
    logic_pb2_grpc.add_RuntimeGatewayServicer_to_server(servicer, server)
    server.add_insecure_port(f"unix://{socket}")
    await server.start()
    return server


__all__ = ["RuntimeGatewayServicer", "serve_gateway", "value_of"]
