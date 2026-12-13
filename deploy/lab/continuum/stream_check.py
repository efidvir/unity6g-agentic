"""The lab check of the Monitoring System's publisher on the Data Continuum: three observations published
through u6g.stream's publisher on the domain's topic of observations, then read back from the stream layer
with their keys, values and headers.

It runs in the cluster, in the image of the fault proxy (the Job of check-job.yaml), from u6g-lab, which the
stream layer's NetworkPolicy admits:

    python /opt/u6g/continuum-check.py --bootstrap stream-kafka.u6g-aeros.svc.cluster.local:9092 \\
        --topic u6g.transport.observations

It first waits for the stream layer's port: the node's policy controller can refuse a new pod's first
connections until it knows the pod's address, and the Kafka client tries each address once. The consumer
subscribes to the topic, so its start waits for the topic's partitions; a consumer started without a topic
knows none, since the client's bootstrap asks the broker for no topic. The observations are of the object
u6g-check-object, which no agent's scope holds; the third carries a new version of the metric, whose records
keep the key and the partition of the first two. Each check prints PASS or FAIL with what it found, the
summary follows on every path, and the exit status is 0 where every check passes. SIGTERM, at the Job's
deadline, and SIGINT end the checks as a failed run; the two clients then stop, each within --timeout, and the
summary comes."""

import argparse
import asyncio
import functools
import json
import signal
import sys
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.errors import UnknownTopicOrPartitionError
from u6g.stream import HEADERS, ContinuumPublisher, KafkaProducer, observation_key

BINDING = "b-u6g-check-ms"
OBJECT = "u6g-check-object"
METRICS = (
    "catalog://transport/metric/rsl@1.2.0",
    "catalog://transport/metric/rsl@1.2.0",
    "catalog://transport/metric/rsl@1.3.0",
)


def observation(metric: str, value: float) -> dict[str, Any]:
    moment = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return {
        "envelope": {
            "id": f"obs-check-{uuid.uuid4().hex[:12]}",
            "producer": "tx-1/u6g-check/i-0000",
            "contract": "catalog://transport/contract/link-observation@2.1.0",
            "generation": 1,
            "times": {"event": moment, "windowStart": moment, "windowEnd": moment, "ingest": moment},
            "scope": {"view": 0, "tags": {}},
            "quality": {"coverage": {"inScope": 1, "observed": 1, "missing": []}, "loss": 0.0, "flags": []},
            "sources": ["u6g-check"],
            "pattern": "periodicStream",
        },
        "object": OBJECT,
        "metric": metric,
        "kind": "gauge",
        "unit": "dBm",
        "aggregation": "mean",
        "value": value,
    }


class Check:
    def __init__(self) -> None:
        self.results: list[tuple[str, bool]] = []

    def report(self, name: str, passed: bool, detail: str) -> bool:
        self.results.append((name, passed))
        print(f"{'PASS' if passed else 'FAIL'} {name}: {detail}", flush=True)
        return passed


async def reachable(bootstrap: str, wait_s: float) -> None:
    """Returns once a TCP connection to the first bootstrap address opens; raises the last refusal when the
    wait ends."""
    host, _, port = bootstrap.split(",")[0].strip().rpartition(":")
    ends = time.monotonic() + wait_s
    while True:
        try:
            async with asyncio.timeout(5.0):
                _, writer = await asyncio.open_connection(host.strip("[]"), int(port))
        except OSError:  # TimeoutError among them
            left = ends - time.monotonic()
            if left <= 0:
                raise
            await asyncio.sleep(min(1.0, left))
        else:
            writer.close()
            await writer.wait_closed()
            return


class Signals:
    """SIGTERM cancels the running task, as SIGINT does under asyncio.run, so the Job's deadline and kubectl
    delete end the checks and the clients stop: process 1 of a container ignores a signal it has no handler
    for. While the clients stop, SIGTERM and SIGINT are noted and the stops go to their end; SIGKILL, after
    the pod's grace period, is the one that ends them. SIGINT's earlier handler, asyncio.run's, is restored
    after the stops."""

    def __init__(self) -> None:
        self.loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        if task is None:
            raise RuntimeError("the signals are handled from within the task they cancel")
        self.loop.add_signal_handler(signal.SIGTERM, task.cancel)
        self.interrupt = signal.getsignal(signal.SIGINT)

    def hold(self) -> None:
        self.interrupt = signal.getsignal(signal.SIGINT)
        for held in (signal.SIGTERM, signal.SIGINT):
            note = functools.partial(print, f"{held.name} while the clients stop, which goes on", flush=True)
            self.loop.add_signal_handler(held, note)

    def close(self) -> None:
        self.loop.remove_signal_handler(signal.SIGTERM)
        if self.loop.remove_signal_handler(signal.SIGINT):
            signal.signal(signal.SIGINT, self.interrupt)


async def stop(name: str, client: Any, limit_s: float) -> None:
    """Stops a client within the limit. A client that does not stop is reported, and the check goes on to
    its summary: the process ends with it."""
    if client is None:
        return
    try:
        async with asyncio.timeout(limit_s):
            await client.stop()
    except Exception as err:  # the summary comes whatever kept the client from stopping
        print(f"the {name} did not stop: {type(err).__name__}: {err}", flush=True)


async def exchange(
    check: Check,
    args: argparse.Namespace,
    consumer: AIOKafkaConsumer,
    producer: KafkaProducer,
    partitions: list[TopicPartition],
) -> None:
    """The three observations published, then read back from the end offsets taken before publishing."""
    ends = await consumer.end_offsets(partitions)
    for partition in partitions:
        consumer.seek(partition, ends[partition])
    async with asyncio.timeout(args.timeout):
        await producer.start()
    publisher = ContinuumPublisher(producer, args.topic, [BINDING], delivery="atLeastOnce")
    documents = [observation(metric, -40.0 - i) for i, metric in enumerate(METRICS)]
    for document in documents:
        await publisher.publish(BINDING, document)
    check.report("publish", publisher.counts.published == len(documents), f"{publisher.counts}")
    wanted = {d["envelope"]["id"]: d for d in documents}
    read: dict[str, tuple[int, int, bytes, bytes, dict[str, str]]] = {}
    deadline = time.monotonic() + args.wait
    while len(read) < len(wanted) and time.monotonic() < deadline:
        batches = await consumer.getmany(timeout_ms=1000)
        for partition, messages in batches.items():
            for message in messages:
                headers = {k: v.decode() for k, v in (message.headers or [])}
                if headers.get("u6g-message") in wanted:
                    read[headers["u6g-message"]] = (
                        partition.partition,
                        message.offset,
                        message.key,
                        message.value,
                        headers,
                    )
    check.report("read back", set(read) == set(wanted), f"{len(read)} of {len(wanted)} records")
    expected_key = observation_key(documents[0])
    for name, document in wanted.items():
        if name not in read:
            continue
        _, _, key, value, headers = read[name]
        check.report(
            f"record {name}",
            key == expected_key
            and json.loads(value) == document
            and list(headers) == list(HEADERS)
            and headers["u6g-binding"] == BINDING
            and headers["u6g-schema"] == document["envelope"]["contract"],
            f"key {key!r}, headers {headers}",
        )
    placed = [read[d["envelope"]["id"]][:2] for d in documents if d["envelope"]["id"] in read]
    one_partition = len({p for p, _ in placed}) == 1
    in_order = [o for _, o in placed] == sorted(o for _, o in placed)
    check.report("one partition, in order", one_partition and in_order, f"(partition, offset) {placed}")


async def run(args: argparse.Namespace) -> int:
    check = Check()
    signals = Signals()
    consumer: AIOKafkaConsumer | None = None
    producer: KafkaProducer | None = None
    try:
        await reachable(args.bootstrap, args.connect)
        consumer = AIOKafkaConsumer(
            args.topic,
            bootstrap_servers=args.bootstrap,
            client_id="u6g-continuum-check",
            enable_auto_commit=False,
        )
        try:
            await consumer.start()  # waits for the topic's partitions, up to the client's request timeout
        except UnknownTopicOrPartitionError as err:
            check.report("the topic", False, f"{args.topic}: {type(err).__name__}, no such topic")
        else:
            partitions = sorted(consumer.assignment())
            numbers = [p.partition for p in partitions]
            if check.report("the topic", bool(partitions), f"{args.topic}: partitions {numbers}"):
                producer = KafkaProducer(
                    args.bootstrap, client_id="u6g-continuum-check", delivery="atLeastOnce"
                )
                await exchange(check, args, consumer, producer, partitions)
    except asyncio.CancelledError:
        task = asyncio.current_task()
        if task is not None:
            task.uncancel()
        check.report("the run", False, "stopped by a signal before its end; the clients stop")
    except Exception as err:  # every failure of the check is reported as the check's
        check.report("the stream layer", False, f"{type(err).__name__}: {err}")
    finally:
        signals.hold()
        await stop("producer", producer, args.timeout)
        await stop("consumer", consumer, args.timeout)
        signals.close()
    failed = [name for name, passed in check.results if not passed]
    print(json.dumps({"checks": len(check.results), "failed": failed}), flush=True)
    return 1 if failed else 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--bootstrap", required=True, help="the stream layer's address, host:port")
    parser.add_argument("--topic", required=True, help="the domain's topic of observations")
    parser.add_argument("--wait", type=float, default=30.0, help="how long the records are awaited, s")
    parser.add_argument(
        "--connect", type=float, default=30.0, help="how long the stream layer's port is awaited, s"
    )
    parser.add_argument(
        "--timeout", type=float, default=30.0, help="the longest start or stop of a Kafka client, s"
    )
    return asyncio.run(run(parser.parse_args(argv)))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
