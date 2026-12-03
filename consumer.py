import base64
import json
import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from threading import Event, Thread

import requests
from cassandra import DriverException
from cassandra.cluster import NoHostAvailable
from confluent_kafka import Consumer, KafkaException
from fastapi import FastAPI, HTTPException

from events import BROKERS, DLQ, GROUP, TOPIC, InvalidEvent, decode, make_producer, publish
from monitoring import DURATION, PROCESSED, admin, metrics, partitions
from storage import WarehouseStore
from warehouse import apply_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


def send_to_dlq(producer, message, original, error, code):
    payload = {
        "original_event": original,
        "error_reason": str(error),
        "error_code": code,
        "failed_at": datetime.now(UTC).isoformat(),
        "kafka_metadata": {
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
        },
    }
    publish(producer, DLQ, message.key(), json.dumps(payload, default=str).encode())


def process_message(consumer, producer, store, message):
    event = {}
    with DURATION.time():
        try:
            event, version = decode(message.value())
        except InvalidEvent as exc:
            raw = base64.b64encode(message.value() or b"").decode()
            send_to_dlq(producer, message, {"raw_base64": raw}, exc, "DECODE_ERROR")
            outcome = "dlq"
        else:
            try:
                outcome = apply_event(store, event, version, message.offset())
            except InvalidEvent as exc:
                original = {**event, "timestamp": event["timestamp"].isoformat()}
                send_to_dlq(producer, message, original, exc, "VALIDATION_ERROR")
                outcome = "dlq"

        if outcome == "applied":
            PROCESSED.labels(event_type=event["event_type"]).inc()

        # Commit the next offset only after Cassandra or the DLQ acknowledged the message.
        for position in consumer.commit(message=message, asynchronous=False):
            if position.error is not None:
                raise KafkaException(position.error)

    log.info("event_id=%s event_type=%s partition=%s offset=%s outcome=%s",
             event.get("event_id"), event.get("event_type"),
             message.partition(), message.offset(), outcome)


def consume(store, stop, assigned):
    producer = make_producer()
    while not stop.is_set():
        consumer = Consumer({
            "bootstrap.servers": BROKERS,
            "group.id": GROUP,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        })
        try:
            consumer.subscribe(
                [TOPIC],
                on_assign=lambda *_: assigned.set(),
                on_revoke=lambda *_: assigned.clear(),
            )
            while not stop.is_set():
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error() is not None:
                    raise KafkaException(message.error())
                process_message(consumer, producer, store, message)
        except (DriverException, NoHostAvailable, KafkaException, requests.RequestException,
                BufferError, TimeoutError):
            log.exception("Processing interrupted. Resume from the committed offset")
        finally:
            assigned.clear()
            consumer.close()
        stop.wait(2)


@asynccontextmanager
async def lifespan(app):
    app.state.store = WarehouseStore()
    app.state.assigned = Event()
    stop = Event()
    worker = Thread(target=consume, args=(app.state.store, stop, app.state.assigned), daemon=True)
    worker.start()
    yield
    stop.set()
    worker.join(timeout=12)
    app.state.store.close()


app = FastAPI(title="Warehouse State Consumer", lifespan=lifespan)
app.get("/metrics")(metrics)


@app.get("/health")
def health():
    try:
        partitions(admin)
    except KafkaException as exc:
        raise HTTPException(503, "Kafka is unavailable") from exc
    try:
        if not app.state.store.healthy():
            raise HTTPException(503, "Warehouse schema is unavailable")
    except (DriverException, NoHostAvailable) as exc:
        raise HTTPException(503, "Cassandra quorum is unavailable") from exc
    if not app.state.assigned.is_set():
        raise HTTPException(503, "Consumer has no partition assignment")
    return {"status": "ok"}
