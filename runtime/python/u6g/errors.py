"""Errors of the platform's gRPC services (guide Annex F, the conventions): a call fails with a status code
and a google.rpc.ErrorInfo detail whose reason is a reason code of the catalog and whose domain names the
service."""

from collections.abc import Iterable, Mapping
from typing import Any, NoReturn

import grpc
import grpc.aio
from google.protobuf import any_pb2
from google.rpc.error_details_pb2 import ErrorInfo
from google.rpc.status_pb2 import Status

DETAILS_KEY = "grpc-status-details-bin"


class ServiceError(Exception):
    """A refusal of a platform service: its status code, its reason code and a message for the caller."""

    def __init__(
        self,
        code: grpc.StatusCode,
        reason: str,
        message: str,
        metadata: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(f"{reason}: {message}")
        self.code = code
        self.reason = reason
        self.message = message
        self.metadata = dict(metadata or {})


def status_details(error: ServiceError, domain: str) -> bytes:
    """The serialized google.rpc.Status of an error, carried in the trailing metadata of the call."""
    detail = any_pb2.Any()
    detail.Pack(ErrorInfo(reason=error.reason, domain=domain, metadata=error.metadata))
    status = Status(code=error.code.value[0], message=error.message, details=[detail])
    return status.SerializeToString()


async def abort(context: "grpc.aio.ServicerContext[Any, Any]", error: ServiceError, domain: str) -> NoReturn:
    """Ends a call of an asyncio servicer with the error, its status and its ErrorInfo."""
    details = status_details(error, domain)
    await context.abort(error.code, error.message, trailing_metadata=((DETAILS_KEY, details),))


def error_info(trailing: Iterable[tuple[str, str | bytes]] | None) -> ErrorInfo | None:
    """The ErrorInfo detail of a failed call, from its trailing metadata."""
    for key, value in trailing or ():
        if key != DETAILS_KEY or not isinstance(value, bytes):
            continue
        for detail in Status.FromString(value).details:
            info = ErrorInfo()
            if detail.Unpack(info):
                return info
    return None


def reason_of(error: grpc.aio.AioRpcError) -> str | None:
    """The reason code of a failed call, or None when the call carried none."""
    info = error_info(error.trailing_metadata())
    return info.reason if info is not None else None
