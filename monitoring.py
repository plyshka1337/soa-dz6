from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from events import BROKERS, GROUP, TOPIC

LAG = Gauge("consumer_lag", "Latest minus committed offset", ["partition"])
PROCESSED = Counter("events_processed_total", "Events applied to the warehouse", ["event_type"])
DURATION = Histogram("event_processing_duration_seconds", "Time to process one Kafka message")
CASSANDRA_WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra write requests")

admin = AdminClient({"bootstrap.servers": BROKERS})
app = FastAPI(title="Warehouse Lag Monitor")


def partitions(client):
    topic = client.list_topics(TOPIC, timeout=2).topics[TOPIC]
    if topic.error is not None:
        raise KafkaException(topic.error)
    return [TopicPartition(TOPIC, number) for number in topic.partitions]


@app.get("/health")
def health():
    try:
        partitions(admin)
    except KafkaException as exc:
        raise HTTPException(503, "Kafka is unavailable") from exc
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    # Query the group's offsets without subscribing or joining the group.
    client = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": GROUP,
        "enable.auto.commit": False,
    })
    try:
        for position in client.committed(partitions(client), timeout=2):
            if position.error is not None:
                raise KafkaException(position.error)
            first, latest = client.get_watermark_offsets(position, timeout=2)
            committed = position.offset if position.offset >= 0 else first
            LAG.labels(partition=str(position.partition)).set(max(0, latest - committed))
    except KafkaException as exc:
        raise HTTPException(503, "Kafka offsets are unavailable") from exc
    finally:
        client.close()
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
