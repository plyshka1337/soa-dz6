import json
import os

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, NoHostAvailable
from cassandra.query import BatchStatement, BatchType

from monitoring import CASSANDRA_WRITE_ERRORS


class WarehouseStore:
    def __init__(self):
        self.cluster = Cluster(
            os.environ["CASSANDRA_HOSTS"].split(","),
            execution_profiles={
                EXEC_PROFILE_DEFAULT: ExecutionProfile(
                    consistency_level=ConsistencyLevel.QUORUM, request_timeout=8,
                ),
            },
            connect_timeout=3,
        )
        self.db = self.cluster.connect()
        self.read_stock = self.db.prepare(
            "SELECT available_quantity, reserved_quantity, supplier_id FROM warehouse.inventory_by_product_zone "
            "WHERE product_id = ? AND zone_id = ?"
        )
        self.read_total = self.db.prepare(
            "SELECT total_available, total_reserved, last_event_ms FROM warehouse.inventory_by_product "
            "WHERE product_id = ?"
        )
        self.read_zone = self.db.prepare("SELECT capacity FROM warehouse.zones WHERE zone_id = ?")
        self.read_zone_stocks = self.db.prepare(
            "SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id = ?"
        )
        self.read_order = self.db.prepare(
            "SELECT status, items, last_event_ms FROM warehouse.orders WHERE order_id = ?"
        )
        self.read_event = self.db.prepare(
            "SELECT status, plan FROM warehouse.processed_events WHERE event_id = ?"
        )
        self.save_event = self.db.prepare(
            "INSERT INTO warehouse.processed_events "
            "(event_id, event_type, event_at, product_id, schema_version, kafka_offset, "
            "status, plan, supplier_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self.finish_event = self.db.prepare(
            "UPDATE warehouse.processed_events SET status = 'APPLIED', plan = null WHERE event_id = ?"
        )
        self.write_product_zone = self.db.prepare(
            "INSERT INTO warehouse.inventory_by_product_zone "
            "(product_id, zone_id, available_quantity, reserved_quantity, supplier_id) "
            "VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?"
        )
        self.write_zone_stock = self.db.prepare(
            "INSERT INTO warehouse.inventory_by_zone "
            "(product_id, zone_id, available_quantity, reserved_quantity, supplier_id) "
            "VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?"
        )
        self.write_product_total = self.db.prepare(
            "INSERT INTO warehouse.inventory_by_product (product_id, total_available, total_reserved, last_event_ms) "
            "VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
        )
        self.write_order = self.db.prepare(
            "INSERT INTO warehouse.orders (order_id, status, items, last_event_ms) "
            "VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
        )

    def close(self):
        self.cluster.shutdown()

    def stock(self, product_id, zone_id):
        row = self.db.execute(self.read_stock, (product_id, zone_id)).one()
        return row or (0, 0, None)

    def total(self, product_id):
        row = self.db.execute(self.read_total, (product_id,)).one()
        return row or (0, 0, None)

    def zone(self, zone_id):
        return self.db.execute(self.read_zone, (zone_id,)).one()

    def zone_usage(self, zone_id):
        rows = self.db.execute(self.read_zone_stocks, (zone_id,))
        return sum(row.available_quantity + row.reserved_quantity for row in rows)

    def order(self, order_id):
        return self.db.execute(self.read_order, (order_id,)).one()

    def event(self, event_id):
        return self.db.execute(self.read_event, (event_id,)).one()

    def healthy(self):
        return self.db.execute(self.read_zone, ("ZONE-A",), timeout=2).one() is not None

    def execute_write(self, statement, params=None):
        try:
            self.db.execute(statement, params)
        except (DriverException, NoHostAvailable):
            CASSANDRA_WRITE_ERRORS.inc()
            raise

    def remember(self, event, version, offset, plan):
        status = "PENDING" if plan is not None else "STALE"
        self.execute_write(self.save_event, (
            event["event_id"], event["event_type"], event["timestamp"],
            event.get("product_id"), version, offset, status,
            json.dumps(plan) if plan is not None else None,
            event.get("supplier_id") if version == 2 else None,
        ))

    def apply(self, plan):
        # A replay uses the same absolute values and the same mutation timestamp.
        timestamp = plan["offset"] + 1
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        for stock in plan["stocks"]:
            batch.add(self.write_product_zone, (*stock, timestamp))
            batch.add(self.write_zone_stock, (*stock, timestamp))
        for total in plan["totals"]:
            batch.add(self.write_product_total, (*total, timestamp))
        if plan["order"] is not None:
            batch.add(self.write_order, (*plan["order"], timestamp))
        self.execute_write(batch)

    def mark_applied(self, event_id):
        self.execute_write(self.finish_event, (event_id,))
