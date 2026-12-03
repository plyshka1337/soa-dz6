import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from threading import Lock
from uuid import UUID, uuid4

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi import FastAPI, HTTPException, Query

from events import BROKERS, DLQ, TOPIC, encode, make_producer, publish, register_schemas

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app):
    admin = AdminClient({"bootstrap.servers": BROKERS})
    topics = [NewTopic(name, num_partitions=1, replication_factor=1) for name in (TOPIC, DLQ)]
    for future in admin.create_topics(topics, request_timeout=15).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    app.state.writers = register_schemas()
    app.state.producer = make_producer()
    app.state.lock = Lock()
    yield


app = FastAPI(title="Warehouse WMS", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/events", status_code=201)
def send_event(event: dict, version: int = Query(1, ge=1, le=2)):
    try:
        event["event_id"] = str(UUID(event["event_id"])) if "event_id" in event else str(uuid4())
        timestamp = (datetime.fromisoformat(event["timestamp"])
                     if "timestamp" in event else datetime.now(UTC))
        if timestamp.tzinfo is None:
            raise ValueError("timestamp needs a timezone")
        event["timestamp"] = timestamp.astimezone(UTC)
        is_receipt = event.get("event_type") == "PRODUCT_RECEIVED"
        if not is_receipt and version != 1:
            raise ValueError("Version 2 applies to PRODUCT_RECEIVED")
        writer = app.state.writers[version if is_receipt else "operation"]
        payload = encode(event, writer)
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
        raise HTTPException(422, str(exc)) from exc

    try:
        with app.state.lock:
            message = publish(app.state.producer, TOPIC, b"warehouse", payload)
    except (KafkaException, TimeoutError, BufferError) as exc:
        log.exception("Publish failed event_id=%s", event["event_id"])
        raise HTTPException(503, "Kafka publication failed") from exc

    log.info("Published event_id=%s event_type=%s partition=%s offset=%s",
             event["event_id"], event["event_type"], message.partition(), message.offset())
    return {"event_id": event["event_id"], "partition": message.partition(), "offset": message.offset()}
