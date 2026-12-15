"""The records of admission's requests (specification Section 16.1): each request taken, with the time it was
first taken, and its record as it stands, where a process started again finds them.

The time a request was first taken fixes its grant's issue time, so that a run that stopped and runs again
signs the same claims. Two keep them: MemoryRecords in the process, for the tests and the development kit, and
u6g_admission.postgres on the AI/ML domain's PostgreSQL, beside the registry's store."""

from typing import Protocol

from u6g.generated.admission.instantiation_record_schema import InstantiationRecord
from u6g.generated.admission.instantiation_request_schema import InstantiationRequest


class Records(Protocol):
    async def take(self, request: InstantiationRequest, at: int) -> tuple[InstantiationRequest, int]:
        """The request held under the request's identity and the time it was first taken: the request given,
        taken at at, where none is held."""
        ...

    async def request(self, request_id: str) -> InstantiationRequest | None:
        """The request held under an identity."""
        ...

    async def keep(self, record: InstantiationRecord) -> None:
        """Keeps a request's record as it stands, replacing the one kept."""
        ...

    async def record(self, request_id: str) -> InstantiationRecord | None:
        """The record kept of a request."""
        ...


class MemoryRecords:
    """The records in the process: a process started again holds none of them."""

    def __init__(self) -> None:
        self._requests: dict[str, tuple[InstantiationRequest, int]] = {}
        self._records: dict[str, InstantiationRecord] = {}

    async def take(self, request: InstantiationRequest, at: int) -> tuple[InstantiationRequest, int]:
        held = self._requests.setdefault(request.id, (request.model_copy(deep=True), at))
        return held[0].model_copy(deep=True), held[1]

    async def request(self, request_id: str) -> InstantiationRequest | None:
        held = self._requests.get(request_id)
        return None if held is None else held[0].model_copy(deep=True)

    async def keep(self, record: InstantiationRecord) -> None:
        self._records[record.id] = record.model_copy(deep=True)

    async def record(self, request_id: str) -> InstantiationRecord | None:
        found = self._records.get(request_id)
        return None if found is None else found.model_copy(deep=True)


__all__ = ["MemoryRecords", "Records"]
