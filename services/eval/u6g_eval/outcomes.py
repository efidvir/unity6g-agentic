"""The outcome stream as evaluation reads it (specification Sections 14.4 and 16.4): each Actuator publishes
the execution feedback of each transaction it closes on its domain's outcome stream, u6g.outcomes.<domain>,
a record keyed by the agent's instance (u6g.stream.records), and evaluation keeps each instance's final
outcomes for the windows it evaluates.

- A record holds the instance as its key, the execution feedback as its value and the producer's generation
  among its headers; its feedback names the same instance and generation. A record that is no such record is
  refused with what it lacks (OutcomeRecordRefused), counted, and the reading goes on.
- The log keeps each instance's final outcomes with their generation, each transaction once: the stream
  delivers at least once, so a feedback delivered again counts once. A repeat whose outcome or generation
  differs from the one kept is a conflict: the first stays, and the conflict is counted and logged, as a
  transaction closes once. A provisional outcome and the activation gate's synthetic one count for nothing
  (u6g_eval.summary.Outcome.of).
- The log keeps the outcomes of its span, `keep_s` back from the wall clock, the longest window evaluation
  evaluates, and forgets those further back; an outcome delivered after its time has left the span is past,
  and kept no more.
- The reader follows the topic through the records the site gives (Records): the stream layer's Kafka
  (KafkaRecords), from the first record of the span on each start, as the log is held in memory."""

import bisect
import json
import logging
import re
import ssl
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol

from u6g.contracts import ExecutionFeedback
from u6g.stream import StreamRecord, StreamUnavailable

from u6g_eval.summary import Outcome

logger = logging.getLogger(__name__)

Added = Literal["kept", "repeat", "conflict", "past"]
"""What the log did with an outcome: kept it, or left it as a repeat of one kept, as a conflict with one kept,
or as past its span."""


class OutcomeRecordRefused(ValueError):
    """A record of the outcome stream evaluation cannot take: what it lacks."""


@dataclass(frozen=True)
class Received:
    """What one record of the outcome stream holds: its instance, its generation and its outcome, None where
    the outcome counts for nothing."""

    instance: str
    generation: int
    outcome: Outcome | None


def _instance(record: StreamRecord) -> str:
    try:
        instance = json.loads(record.key)
    except ValueError as err:
        raise OutcomeRecordRefused(f"the key is no JSON: {err}") from err
    if not isinstance(instance, str) or not instance:
        raise OutcomeRecordRefused(f"the key {record.key!r} names no instance")
    return instance


def _generation(record: StreamRecord) -> int:
    try:
        header = record.header("u6g-generation")
    except UnicodeDecodeError as err:
        raise OutcomeRecordRefused(f"the header u6g-generation is no text: {err}") from err
    if header is None or not re.fullmatch("[0-9]+", header):
        raise OutcomeRecordRefused(f"the header u6g-generation {header!r} is no generation")
    return int(header)


def received(record: StreamRecord) -> Received:
    """The instance, generation and outcome of a record of the outcome stream. OutcomeRecordRefused for a
    record that is no execution feedback of its key's instance and its header's generation."""
    instance, generation = _instance(record), _generation(record)
    try:
        document = json.loads(record.value)
        found = ExecutionFeedback.model_validate(document)
        outcome = Outcome.of(document)
    except ValueError as err:
        raise OutcomeRecordRefused(f"the value is no execution feedback: {str(err).splitlines()[0]}") from err
    if found.envelope.producer != instance:
        raise OutcomeRecordRefused(
            f"the feedback's producer {found.envelope.producer} is not the key's {instance}"
        )
    if found.envelope.generation != generation:
        raise OutcomeRecordRefused(
            f"the feedback's generation {found.envelope.generation} is not the header's {generation}"
        )
    return Received(instance, generation, outcome)


@dataclass
class _Kept:
    outcomes: list[tuple[int, Outcome]] = field(default_factory=list)
    """The generation and the outcome, in the order of the outcomes' times."""
    transactions: dict[str, tuple[int, Outcome]] = field(default_factory=dict)


class OutcomeLog:
    """The final outcomes of each instance with their generations, each transaction once, over the span of the
    longest window evaluation evaluates."""

    def __init__(self, keep_s: float, *, wall: Callable[[], datetime] | None = None) -> None:
        if not keep_s > 0:
            raise ValueError(f"the log keeps a span above 0 s, found {keep_s}")
        self.keep = timedelta(seconds=keep_s)
        self._wall = wall or (lambda: datetime.now(UTC))
        self._kept: dict[str, _Kept] = {}

    def add(self, instance: str, generation: int, outcome: Outcome) -> Added:
        """Keeps an outcome of an instance's generation; a repeat, a conflict or an outcome past the span
        changes nothing."""
        horizon = self._wall() - self.keep
        if outcome.at < horizon:
            return "past"
        kept = self._kept.setdefault(instance, _Kept())
        self._forget(kept, horizon)
        first = kept.transactions.get(outcome.transaction)
        if first is not None:
            return "repeat" if first == (generation, outcome) else "conflict"
        bisect.insort(kept.outcomes, (generation, outcome), key=lambda pair: pair[1].at)
        kept.transactions[outcome.transaction] = (generation, outcome)
        return "kept"

    def within(
        self, instance: str, start: datetime, end: datetime, generation: int | None = None
    ) -> list[Outcome]:
        """The outcomes of an instance in [start, end), of one generation or of all, in the order of their
        times."""
        kept = self._kept.get(instance)
        if kept is None:
            return []
        self._forget(kept, self._wall() - self.keep)
        return [
            outcome
            for found, outcome in kept.outcomes
            if start <= outcome.at < end and (generation is None or found == generation)
        ]

    def instances(self) -> list[str]:
        """The instances with an outcome in the span."""
        self.forget()
        return sorted(self._kept)

    def held(self) -> int:
        """The number of outcomes the log holds, for the service's metrics."""
        return sum(len(kept.transactions) for kept in self._kept.values())

    def forget(self) -> None:
        """Forgets the outcomes past the span, and the instances left with none."""
        horizon = self._wall() - self.keep
        for instance, kept in list(self._kept.items()):
            self._forget(kept, horizon)
            if not kept.outcomes:
                del self._kept[instance]

    @staticmethod
    def _forget(kept: _Kept, horizon: datetime) -> None:
        gone = bisect.bisect_left(kept.outcomes, horizon, key=lambda pair: pair[1].at)
        for _, outcome in kept.outcomes[:gone]:
            del kept.transactions[outcome.transaction]
        del kept.outcomes[:gone]


class Records(Protocol):
    """The records of the outcome stream, in the order of each partition."""

    def records(self) -> AsyncIterator[StreamRecord]: ...


@dataclass
class Counted:
    """What the reader read, and what it did with each record."""

    read: int = 0
    kept: int = 0
    repeats: int = 0
    conflicts: int = 0
    past: int = 0
    uncounted: int = 0
    """Records of outcomes that count for nothing: provisional, or the gate's."""
    refused: int = 0


class OutcomeReader:
    """Follows the outcome stream into the log, counting what it reads."""

    def __init__(self, records: Records, log: OutcomeLog) -> None:
        self.records = records
        self.log = log
        self.counted = Counted()

    async def run(self) -> None:
        """Reads until the records end; a record refused is logged and counted, and the reading goes on.
        StreamUnavailable where the stream layer cannot be reached."""
        async for record in self.records.records():
            self.take(record)

    def take(self, record: StreamRecord) -> None:
        self.counted.read += 1
        try:
            found = received(record)
        except OutcomeRecordRefused as err:
            self.counted.refused += 1
            logger.warning("a record of the outcome stream is refused: %s", err)
            return
        if found.outcome is None:
            self.counted.uncounted += 1
            return
        added = self.log.add(found.instance, found.generation, found.outcome)
        if added == "kept":
            self.counted.kept += 1
        elif added == "repeat":
            self.counted.repeats += 1
        elif added == "past":
            self.counted.past += 1
        else:
            self.counted.conflicts += 1
            logger.warning(
                "the transaction %s of %s closed again with another outcome, %s; the first stays",
                found.outcome.transaction,
                found.instance,
                found.outcome.kind,
            )


class KafkaRecords:
    """The outcome topic through a Kafka consumer (aiokafka) of each of its partitions, apart from any
    consumer group: the log it fills is held in memory, so each start reads again from the first record of
    the last `since_s` on each partition, by the records' times. StreamUnavailable where the stream layer
    cannot be reached or holds no such topic. TLS where a context is given."""

    def __init__(
        self,
        bootstrap: str,
        topic: str,
        *,
        since_s: float,
        client_id: str,
        ssl_context: ssl.SSLContext | None = None,
        request_timeout_s: float = 10.0,
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        if not topic:
            raise ValueError("the reader names its topic")
        if not since_s > 0:
            raise ValueError(f"the reader starts above 0 s back, found {since_s}")
        self.topic = topic
        self.since = timedelta(seconds=since_s)
        self._wall = wall or (lambda: datetime.now(UTC))
        self._options: dict[str, Any] = {
            "bootstrap_servers": bootstrap,
            "client_id": client_id,
            "group_id": None,
            "enable_auto_commit": False,
            "auto_offset_reset": "earliest",
            "request_timeout_ms": int(request_timeout_s * 1000),
            "security_protocol": "SSL" if ssl_context is not None else "PLAINTEXT",
            "ssl_context": ssl_context,
        }

    async def records(self) -> AsyncIterator[StreamRecord]:
        from aiokafka import AIOKafkaConsumer, TopicPartition
        from aiokafka.errors import KafkaError

        consumer = AIOKafkaConsumer(**self._options)
        try:
            await consumer.start()
            partitions = consumer.partitions_for_topic(self.topic)
            if partitions is None:  # the consumer's first metadata may be older than the topic
                await consumer.topics()
                partitions = consumer.partitions_for_topic(self.topic)
            if not partitions:
                raise StreamUnavailable(f"{self.topic}: the stream layer holds no such topic")
            assigned = [TopicPartition(self.topic, p) for p in sorted(partitions)]
            consumer.assign(assigned)
            since = int((self._wall() - self.since).timestamp() * 1000)
            starts = await consumer.offsets_for_times(dict.fromkeys(assigned, since))
            for partition in assigned:
                start = starts.get(partition)
                if start is None:  # no record of the partition is as recent: it is read from its end
                    await consumer.seek_to_end(partition)
                else:
                    consumer.seek(partition, start.offset)
            async for message in consumer:
                headers = tuple((str(k), bytes(v)) for k, v in message.headers or ())
                yield StreamRecord(bytes(message.key or b""), bytes(message.value or b""), headers)
        except KafkaError as err:
            raise StreamUnavailable(f"{self.topic}: {type(err).__name__}: {err}") from err
        finally:
            await consumer.stop()


__all__ = [
    "Added",
    "Counted",
    "KafkaRecords",
    "OutcomeLog",
    "OutcomeReader",
    "OutcomeRecordRefused",
    "Received",
    "Records",
    "received",
]
