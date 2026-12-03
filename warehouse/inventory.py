from collections import defaultdict
from datetime import datetime, timezone
import json

from warehouse.stream import InvalidEvent


def event_time(value):
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.utcoffset() is None:
            raise ValueError("timezone is required")
        elapsed = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return elapsed // datetime.resolution
    except (ValueError, OverflowError) as exc:
        raise InvalidEvent("invalid event timestamp") from exc


def identifier(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 160:
        raise InvalidEvent("expected a non-empty identifier of at most 160 characters")
    return value


def quantity(value, minimum=1):
    if value < minimum:
        raise InvalidEvent(f"quantity {value} is below {minimum}")
    return value


def plan_event(store, kind, event):
    identifier(event["event_id"])
    stamp = event_time(event["timestamp"])
    changes = defaultdict(lambda: [0, 0, 0])
    order_update = None
    counted = None
    if kind.startswith("ORDER_"):
        order_id = identifier(event["order_id"])
        order = store.order(order_id)
        if order and stamp <= order.last_event_us:
            return {"outcome": "stale"}
        if kind == "ORDER_CREATED":
            if order:
                raise InvalidEvent("order already exists")
            items = event["items"]
            if not 1 <= len(items) <= 16:
                raise InvalidEvent("expected 1 to 16 order lines")
            status = "CREATED"
        else:
            if not order or order.status != "CREATED":
                raise InvalidEvent("order must exist and be open")
            items = json.loads(order.items)
            status = "COMPLETED"
        for item in items:
            key = identifier(item["product_id"]), identifier(item["zone_id"])
            units = quantity(item["quantity"])
            delta = changes[key]
            if status == "CREATED":
                delta[0] -= units
                delta[1] += units
                delta[2] += units
            else:
                delta[1] -= units
                delta[2] -= units
        order_update = [order_id, status, json.dumps(items), stamp]
    else:
        product = identifier(event["product_id"])
        if kind == "PRODUCT_MOVED":
            source, dest = identifier(event["from_zone"]), identifier(event["to_zone"])
            if source == dest:
                raise InvalidEvent("move requires two different zones")
            units = quantity(event["quantity"])
            changes[product, source][0] -= units
            changes[product, dest][0] += units
        else:
            key = product, identifier(event["zone_id"])
            delta = changes[key]
            if kind == "INVENTORY_COUNTED":
                counted = quantity(event["counted_quantity"], minimum=0)
            else:
                units = quantity(event["quantity"])
                factors = {"PRODUCT_RECEIVED": (1, 0), "PRODUCT_SHIPPED": (-1, 0),
                           "PRODUCT_RESERVED": (-1, 1), "PRODUCT_RELEASED": (1, -1)}
                a, r = factors[kind]
                delta[0], delta[1] = a * units, r * units

    current = {key: store.stock(*key) for key in changes}
    if any(row and stamp <= row.last_event_us for row in current.values()):
        return {"outcome": "stale"}

    stocks, totals = [], []
    net = defaultdict(lambda: [0, 0])
    for (product, zone), (da, dr, owned) in changes.items():
        row = current[product, zone]
        available, reserved, assigned = (row.available, row.reserved, row.order_reserved) if row else (0, 0, 0)
        if counted is not None:
            da = counted - available
        available, reserved, assigned = available + da, reserved + dr, assigned + owned
        if available < 0 or reserved < assigned or assigned < 0:
            raise InvalidEvent(f"insufficient stock or free reservation for {product} in {zone}")
        stocks.append([product, zone, available, reserved, assigned, stamp])
        net[product][0] += da
        net[product][1] += dr
    for product, (da, dr) in net.items():
        total = store.total(product)
        totals.append([product, da + (total.total_available if total else 0),
                       dr + (total.total_reserved if total else 0)])
    return {"outcome": "applied", "stocks": stocks, "totals": totals, "order": order_update}
