import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from events import InvalidEvent

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MILLISECOND = timedelta(milliseconds=1)
QUANTITY_CHANGES = {
    "PRODUCT_RECEIVED": (1, 0),
    "PRODUCT_SHIPPED": (-1, 0),
    "PRODUCT_RESERVED": (-1, 1),
    "PRODUCT_RELEASED": (1, -1),
}


@dataclass(frozen=True)
class StockChange:
    product_id: str
    zone_id: str
    available: int = 0
    reserved: int = 0
    counted: int | None = None


def identifier(record, field):
    value = record.get(field)
    if not isinstance(value, str) or not value.strip():
        raise InvalidEvent(f"{field} is required")
    return value


def quantity(record, field="quantity", minimum=1):
    value = record.get(field)
    if type(value) is not int or value < minimum:
        raise InvalidEvent(f"Invalid {field}: {value} (must be >= {minimum})")
    return value


def product_changes(event):
    kind = event["event_type"]
    product = identifier(event, "product_id")
    zone = identifier(event, "zone_id")
    if kind == "INVENTORY_COUNTED":
        return [StockChange(product, zone, counted=quantity(event, "counted_quantity", 0))]

    amount = quantity(event)
    if kind == "PRODUCT_MOVED":
        target = identifier(event, "to_zone_id")
        if zone == target:
            raise InvalidEvent("Source and destination zones must differ")
        return [StockChange(product, zone, -amount), StockChange(product, target, amount)]

    if kind not in QUANTITY_CHANGES:
        raise InvalidEvent(f"Unsupported event_type {kind}")
    available, reserved = QUANTITY_CHANGES[kind]
    return [StockChange(product, zone, available * amount, reserved * amount)]


def order_changes(store, event, event_ms):
    order_id = identifier(event, "order_id")
    current = store.order(order_id)
    if current is not None and event_ms <= current.last_event_ms:
        return None, None

    if event["event_type"] == "ORDER_CREATED":
        if current is not None:
            raise InvalidEvent(f"Order {order_id} already exists")
        items = event.get("items")
        if not items:
            raise InvalidEvent("Order needs at least one item")
        status = "CREATED"
        available, reserved = -1, 1
    else:
        if current is None or current.status != "CREATED":
            raise InvalidEvent(f"Order {order_id} must have status CREATED")
        items = json.loads(current.items)
        status = "COMPLETED"
        available, reserved = 0, -1

    changes = []
    for item in items:
        amount = quantity(item)
        changes.append(StockChange(
            identifier(item, "product_id"), identifier(item, "zone_id"),
            available * amount, reserved * amount,
        ))
    return changes, [order_id, status, json.dumps(items), event_ms]


def build_plan(store, event, version, offset):
    event_ms = (event["timestamp"] - EPOCH) // MILLISECOND
    kind = event["event_type"]
    order = None
    if kind in ("ORDER_CREATED", "ORDER_COMPLETED"):
        changes, order = order_changes(store, event, event_ms)
        if changes is None:
            return None
    else:
        changes = product_changes(event)

    # Move and order events are checked as a whole before changing any balances.
    totals = {product: store.total(product) for product in {item.product_id for item in changes}}
    if any(last is not None and event_ms <= last for _, _, last in totals.values()):
        return None

    supplier_id = event.get("supplier_id") if version == 2 else None
    if supplier_id is not None and not supplier_id.strip():
        raise InvalidEvent("supplier_id must be nonempty or null")

    stocks = {}
    zones = {}
    zone_deltas = defaultdict(int)
    for change in changes:
        product, zone = change.product_id, change.zone_id
        if zone not in zones:
            record = store.zone(zone)
            if record is None:
                raise InvalidEvent(f"Unknown zone {zone}")
            zones[zone] = record.capacity

        key = product, zone
        if key not in stocks:
            stocks[key] = store.stock(product, zone)
        available, reserved, previous_supplier = stocks[key]
        next_available = change.counted if change.counted is not None else available + change.available
        next_reserved = reserved + change.reserved
        if next_available < 0 or next_reserved < 0:
            raise InvalidEvent(f"Insufficient stock for {product} in {zone}")

        stocks[key] = (
            next_available, next_reserved,
            supplier_id if kind == "PRODUCT_RECEIVED" else previous_supplier,
        )
        total_available, total_reserved, _ = totals[product]
        available_delta = next_available - available
        reserved_delta = next_reserved - reserved
        totals[product] = total_available + available_delta, total_reserved + reserved_delta, event_ms
        zone_deltas[zone] += available_delta + reserved_delta

    for zone, delta in zone_deltas.items():
        if delta > 0 and store.zone_usage(zone) + delta > zones[zone]:
            raise InvalidEvent(f"Capacity exceeded for {zone}")

    return {
        "offset": offset,
        "stocks": [[*key, *stock] for key, stock in stocks.items()],
        "totals": [[product, *total] for product, total in totals.items()],
        "order": order,
    }


def apply_event(store, event, version, offset):
    event_id = event["event_id"]
    previous = store.event(event_id)
    if previous is not None:
        if previous.status != "PENDING":
            return "duplicate"
        plan = json.loads(previous.plan)
    else:
        plan = build_plan(store, event, version, offset)
        # Keep the plan before the batch so a crash cannot apply a delta twice.
        store.remember(event, version, offset, plan)
        if plan is None:
            return "stale"

    store.apply(plan)
    store.mark_applied(event_id)
    return "applied"
