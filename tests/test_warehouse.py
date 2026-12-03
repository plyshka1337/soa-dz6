import json
import time
import unittest
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import requests
from confluent_kafka import Consumer, TopicPartition

from events import BROKERS, DLQ, GROUP, RECEIPT_SUBJECT, REGISTRY, TOPIC
from storage import WarehouseStore

WMS = "http://wms:8000"
CONSUMER = "http://consumer:8000"


class WarehouseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.store = WarehouseStore()
        cls.probe = Consumer({
            "bootstrap.servers": BROKERS,
            "group.id": GROUP,
            "enable.auto.commit": False,
        })

    @classmethod
    def tearDownClass(cls):
        cls.probe.close()
        cls.store.close()

    def setUp(self):
        self.sku = f"test-{uuid4().hex[:12]}"
        self.now = datetime.now(UTC)

    def event(self, kind, **fields):
        self.now += timedelta(seconds=1)
        return {
            "event_id": str(uuid4()),
            "event_type": kind,
            "timestamp": self.now.isoformat(),
            **fields,
        }

    def send(self, body, version=1):
        response = requests.post(f"{WMS}/events", params={"version": version}, json=body, timeout=15)
        self.assertEqual(response.status_code, 201, response.text)
        result = response.json()
        self.assertEqual(result["event_id"], body["event_id"])
        partition = TopicPartition(TOPIC, result["partition"])
        for _ in range(35):
            position = self.probe.committed([partition], timeout=3)[0]
            if position.offset > result["offset"]:
                return result
            time.sleep(0.5)
        self.fail(f"Offset {result['offset']} was not committed")

    def change(self, kind, amount, zone="ZONE-A", **fields):
        return self.send(self.event(kind, product_id=self.sku, zone_id=zone, quantity=amount, **fields))

    def stock(self, product=None, zone="ZONE-A"):
        return tuple(self.store.stock(product or self.sku, zone))

    def test_01_warehouse_cycle(self):
        self.change("PRODUCT_RECEIVED", 100)
        self.assertEqual(self.stock()[:2], (100, 0))
        self.assertEqual(tuple(self.store.total(self.sku))[:2], (100, 0))

        self.change("PRODUCT_RESERVED", 30)
        self.assertEqual(self.stock()[:2], (70, 30))
        self.change("PRODUCT_MOVED", 20, to_zone_id="ZONE-B")
        self.assertEqual(self.stock()[:2], (50, 30))
        self.assertEqual(self.stock(zone="ZONE-B")[:2], (20, 0))

        self.change("PRODUCT_SHIPPED", 10)
        self.assertEqual(self.stock()[:2], (40, 30))
        other = f"{self.sku}-other"
        self.send(self.event("PRODUCT_RECEIVED", product_id=other, zone_id="ZONE-B", quantity=5))
        order_id = f"order-{self.sku}"
        self.send(self.event("ORDER_CREATED", order_id=order_id, items=[
            {"product_id": self.sku, "zone_id": "ZONE-A", "quantity": 15},
            {"product_id": other, "zone_id": "ZONE-B", "quantity": 2},
        ]))
        self.assertEqual(self.store.order(order_id).status, "CREATED")
        self.assertEqual(self.stock()[:2], (25, 45))
        self.assertEqual(self.stock(other, "ZONE-B")[:2], (3, 2))

        self.send(self.event("ORDER_COMPLETED", order_id=order_id))
        self.assertEqual(self.store.order(order_id).status, "COMPLETED")
        self.assertEqual(self.stock()[:2], (25, 30))
        self.assertEqual(self.stock(other, "ZONE-B")[:2], (3, 0))

        self.change("PRODUCT_RELEASED", 5)
        self.assertEqual(self.stock()[:2], (30, 25))
        self.send(self.event(
            "INVENTORY_COUNTED", product_id=self.sku, zone_id="ZONE-A", counted_quantity=37,
        ))
        self.assertEqual(self.stock()[:2], (37, 25))
        self.assertEqual(tuple(self.store.total(self.sku))[:2], (57, 25))

    def test_02_duplicate(self):
        event = self.event("PRODUCT_RECEIVED", product_id=self.sku, zone_id="ZONE-A", quantity=50)
        first = self.send(event)
        self.assertEqual(self.stock()[:2], (50, 0))
        second = self.send(event)
        self.assertGreater(second["offset"], first["offset"])
        self.assertEqual(self.stock()[:2], (50, 0))
        self.assertEqual(self.store.event(UUID(event["event_id"])).status, "APPLIED")

    def test_03_projections(self):
        self.change("PRODUCT_RECEIVED", 100)
        self.assertEqual(self.stock()[:2], (100, 0))
        self.assertEqual(tuple(self.store.total(self.sku))[:2], (100, 0))
        by_zone = self.store.db.execute(
            "SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_zone "
            "WHERE zone_id = %s AND product_id = %s",
            ("ZONE-A", self.sku),
        ).one()
        self.assertEqual(tuple(by_zone), (100, 0))

    def test_04_out_of_order(self):
        start = self.now.replace(hour=12, minute=0, second=0, microsecond=0)
        self.change("PRODUCT_RECEIVED", 100, timestamp=start.isoformat())
        self.change("PRODUCT_SHIPPED", 20, timestamp=(start + timedelta(minutes=5)).isoformat())
        self.assertEqual(self.stock()[:2], (80, 0))
        stale = self.event(
            "PRODUCT_RECEIVED", product_id=self.sku, zone_id="ZONE-A", quantity=50,
            timestamp=(start + timedelta(minutes=2)).isoformat(),
        )
        self.send(stale)
        self.assertEqual(self.stock()[:2], (80, 0))
        self.assertEqual(self.store.event(UUID(stale["event_id"])).status, "STALE")

    def test_05_dlq_and_next_event(self):
        dlq = Consumer({
            "bootstrap.servers": BROKERS,
            "group.id": f"test-dlq-{uuid4()}",
            "enable.auto.commit": False,
        })
        try:
            partition = TopicPartition(DLQ, 0)
            _, end = dlq.get_watermark_offsets(partition, timeout=4)
            dlq.assign([TopicPartition(DLQ, 0, end)])
            invalid = self.event("PRODUCT_SHIPPED", product_id=self.sku, zone_id="ZONE-A", quantity=-5)
            position = self.send(invalid)
            for _ in range(12):
                message = dlq.poll(1)
                if message is not None and message.error() is None:
                    record = json.loads(message.value())
                    if record["original_event"].get("event_id") == invalid["event_id"]:
                        break
            else:
                self.fail("Invalid event is missing from DLQ")

            for key, value in invalid.items():
                if key != "timestamp":
                    self.assertEqual(record["original_event"][key], value)
            self.assertEqual(record["error_code"], "VALIDATION_ERROR")
            self.assertIn("Invalid quantity: -5", record["error_reason"])
            self.assertIn("failed_at", record)
            self.assertEqual(record["kafka_metadata"]["partition"], position["partition"])
            self.assertEqual(record["kafka_metadata"]["offset"], position["offset"])
        finally:
            dlq.close()

        self.change("PRODUCT_RECEIVED", 11)
        self.assertEqual(self.stock()[:2], (11, 0))

    def test_07_health_and_metrics(self):
        self.change("PRODUCT_RECEIVED", 1)
        self.assertEqual(requests.get(f"{CONSUMER}/health", timeout=6).status_code, 200)
        for url in (f"{CONSUMER}/metrics", "http://lag-monitor:8000/metrics"):
            response = requests.get(url, timeout=8)
            response.raise_for_status()
            self.assertIn('consumer_lag{partition="0"}', response.text)
        response = requests.get(f"{CONSUMER}/metrics", timeout=8)
        text = response.text
        self.assertIn('events_processed_total{event_type="PRODUCT_RECEIVED"}', text)
        self.assertIn("event_processing_duration_seconds_bucket", text)
        self.assertIn("cassandra_write_errors_total", text)

    def test_08_schema_evolution(self):
        response = requests.get(f"{REGISTRY}/subjects/{RECEIPT_SUBJECT}/versions", timeout=6)
        response.raise_for_status()
        self.assertEqual(response.json(), [1, 2])

        v1 = self.event("PRODUCT_RECEIVED", product_id=self.sku, zone_id="ZONE-A", quantity=10)
        v2 = self.event(
            "PRODUCT_RECEIVED", product_id=self.sku, zone_id="ZONE-B", quantity=20,
            supplier_id="SUP-001",
        )
        self.send(v1, version=1)
        self.send(v2, version=2)
        self.assertEqual(self.stock(zone="ZONE-A"), (10, 0, None))
        self.assertEqual(self.stock(zone="ZONE-B"), (20, 0, "SUP-001"))
        self.assertEqual(tuple(self.store.total(self.sku))[:2], (30, 0))
        for event, expected in ((v1, (1, None)), (v2, (2, "SUP-001"))):
            row = self.store.db.execute(
                "SELECT schema_version, supplier_id FROM warehouse.processed_events WHERE event_id = %s",
                (UUID(event["event_id"]),),
            ).one()
            self.assertEqual(tuple(row), expected)


if __name__ == "__main__":
    unittest.main()
