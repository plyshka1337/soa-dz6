import io
import json
import logging
import os
import struct
from functools import lru_cache
from pathlib import Path

import requests
from confluent_kafka import KafkaException, Producer
from fastavro import parse_schema, schemaless_reader, schemaless_writer
from fastavro.validation import validate

TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
BROKERS = os.environ["KAFKA_BROKERS"]
REGISTRY = os.environ["SCHEMA_REGISTRY_URL"]
RECEIPT_SUBJECT = "warehouse-events-ProductReceived"
log = logging.getLogger(__name__)


class InvalidEvent(ValueError):
    pass


def register_schemas():
    response = requests.put(f"{REGISTRY}/config", json={"compatibility": "BACKWARD"}, timeout=5)
    response.raise_for_status()
    writers = {}
    for key, subject, filename in [
        (1, RECEIPT_SUBJECT, "product-received-v1.avsc"),
        (2, RECEIPT_SUBJECT, "product-received-v2.avsc"),
        ("operation", "warehouse-events-WarehouseOperation", "warehouse-operation.avsc"),
    ]:
        schema = (Path("schemas") / filename).read_text()
        response = requests.post(
            f"{REGISTRY}/subjects/{subject}/versions",
            json={"schemaType": "AVRO", "schema": schema},
            timeout=10,
        )
        response.raise_for_status()
        schema_id = response.json()["id"]
        writers[key] = schema_id, parse_schema(json.loads(schema))
        log.info("Registered subject=%s schema_id=%s", subject, schema_id)
    return writers


def encode(event, writer):
    schema_id, schema = writer
    validate(event, schema, strict=True)
    data = io.BytesIO()
    # Confluent wire format: magic byte, schema ID, Avro data.
    data.write(struct.pack(">BI", 0, schema_id))
    schemaless_writer(data, schema, event, strict_allow_default=True)
    return data.getvalue()


@lru_cache(maxsize=32)
def writer_schema(schema_id):
    response = requests.get(f"{REGISTRY}/schemas/ids/{schema_id}", timeout=5)
    if response.status_code == 404:
        raise InvalidEvent(f"Unknown schema_id {schema_id}")
    response.raise_for_status()
    definition = response.json()
    if definition.get("schemaType", "AVRO") != "AVRO":
        raise InvalidEvent(f"Schema {schema_id} is not Avro")
    schema = json.loads(definition["schema"])
    if not isinstance(schema, dict) or schema.get("type") != "record":
        raise InvalidEvent(f"Schema {schema_id} is not an Avro record")

    name = schema["name"]
    if "." not in name:
        name = f"{schema.get('namespace', '')}.{name}"
    if name == "warehouse.ProductReceived":
        version = 2 if any(field["name"] == "supplier_id" for field in schema["fields"]) else 1
    elif name == "warehouse.WarehouseOperation":
        version = 1
    else:
        raise InvalidEvent(f"Unsupported schema {name}")
    return parse_schema(schema), version


def decode(data):
    if data is None or len(data) < 5 or data[0] != 0:
        raise InvalidEvent("Missing Avro wire header")
    schema_id = struct.unpack(">I", data[1:5])[0]
    schema, version = writer_schema(schema_id)
    try:
        event = schemaless_reader(io.BytesIO(data[5:]), schema)
    except (ValueError, EOFError, IndexError, TypeError, OverflowError) as exc:
        raise InvalidEvent("Invalid Avro payload") from exc
    return event, version


def make_producer():
    return Producer({
        "bootstrap.servers": BROKERS,
        "acks": "all",
        "enable.idempotence": True,
        "retry.backoff.ms": 200,
        "retry.backoff.max.ms": 2000,
        "message.timeout.ms": 8000,
        "linger.ms": 0,
    })


def publish(producer, topic, key, value):
    delivery = []
    producer.produce(topic, key=key, value=value,
                     on_delivery=lambda error, message: delivery.append((error, message)))
    producer.flush(9)
    if not delivery:
        raise TimeoutError("Kafka acknowledgement timed out")
    error, message = delivery[0]
    if error is not None:
        raise KafkaException(error)
    return message
