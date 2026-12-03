import json
import sys
import time
from datetime import datetime, timedelta, timezone

import requests
from cassandra import ConsistencyLevel, Unavailable
from cassandra.query import SimpleStatement
from confluent_kafka import Consumer, TopicPartition

from warehouse.db import connect
from warehouse.stream import BROKER, DLQ, GROUP, TOPIC, registry

case, run = sys.argv[1:]
db = connect()
group = Consumer({"bootstrap.servers": BROKER, "group.id": GROUP, "enable.auto.commit": False})
base = datetime.now(timezone.utc) - timedelta(days=1)


def until(read, timeout=100):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = read()
        if value:
            return value
        time.sleep(0.5)
    raise AssertionError(f"timed out waiting for {read}")


def sku(name):
    return run + "-" + name


def submit(kind, fields, version=1, *, wait=True):
    response = requests.post(f"http://producer:8000/events/{kind}", params={"version": version},
                             json=fields, timeout=18)
    response.raise_for_status()
    ack = response.json()
    if wait:
        until(lambda: group.committed([TopicPartition(TOPIC, 0)], timeout=5)[0].offset > ack["offset"])
    return ack


def event(kind, product, units, zone="A", **kwargs):
    return submit(kind, {"product_id": product, "zone_id": zone, "quantity": units, **kwargs})


def check(product, zone, available, reserved, totals):
    point = db.execute("SELECT available,reserved FROM inventory_by_product_zone WHERE product_id=%s AND zone_id=%s",
                       (product, zone)).one()
    listing = db.execute("SELECT available,reserved FROM inventory_by_zone WHERE zone_id=%s AND product_id=%s",
                         (zone, product)).one()
    total = db.execute("SELECT total_available,total_reserved FROM inventory_by_product WHERE product_id=%s",
                       (product,)).one()
    assert point == listing == (available, reserved), (point, listing, available, reserved)
    assert total == totals, (total, totals)


def functional():
    product = sku("cycle")
    event("PRODUCT_RECEIVED", product, 100)
    check(product, "A", 100, 0, (100, 0))
    event("PRODUCT_RESERVED", product, 30)
    check(product, "A", 70, 30, (70, 30))
    submit("PRODUCT_MOVED", {"product_id": product, "from_zone": "A", "to_zone": "B", "quantity": 20})
    check(product, "B", 20, 0, (70, 30))
    event("PRODUCT_SHIPPED", product, 10)
    check(product, "A", 40, 30, (60, 30))
    second = sku("second")
    event("PRODUCT_RECEIVED", second, 8)
    order_id = sku("order")
    lines = [{"product_id": product, "zone_id": "A", "quantity": 15},
             {"product_id": second, "zone_id": "A", "quantity": 3}]
    submit("ORDER_CREATED", {"order_id": order_id, "items": lines})
    check(product, "A", 25, 45, (45, 45))
    submit("ORDER_COMPLETED", {"order_id": order_id})
    check(product, "A", 25, 30, (45, 30))
    check(second, "A", 5, 0, (5, 0))
    assert db.execute("SELECT status FROM orders WHERE order_id=%s", (order_id,)).one().status == "COMPLETED"
    event("PRODUCT_RELEASED", product, 10)
    submit("INVENTORY_COUNTED", {"product_id": product, "zone_id": "B", "counted_quantity": 0})
    check(product, "A", 35, 20, (35, 20))
    print("1. stock cycle and multi-line order passed")

    fields = {"product_id": sku("duplicate"), "zone_id": "A", "quantity": 50,
              "event_id": sku("immutable"), "timestamp": base.isoformat()}
    submit("PRODUCT_RECEIVED", fields)
    submit("PRODUCT_RECEIVED", fields)
    check(sku("duplicate"), "A", 50, 0, (50, 0))
    print("2. duplicate delivery passed")
    event("PRODUCT_RECEIVED", sku("views"), 100)
    check(sku("views"), "A", 100, 0, (100, 0))
    print("3. three inventory views agree")

    for kind, minutes, units in [("PRODUCT_RECEIVED", 0, 100), ("PRODUCT_SHIPPED", 5, 20),
                                 ("PRODUCT_RECEIVED", 2, 50)]:
        event(kind, sku("late"), units, timestamp=(base + timedelta(minutes=minutes)).isoformat())
    check(sku("late"), "A", 80, 0, (80, 0))
    print("4. late receipt ignored")

    bad = event("PRODUCT_SHIPPED", product, -5)
    dlq = Consumer({"bootstrap.servers": BROKER, "group.id": sku("test-dlq"), "enable.auto.commit": False})
    dlq.assign([TopicPartition(DLQ, 0, 0)])

    def find_error():
        message = dlq.poll(1)
        if message and not message.error():
            body = json.loads(message.value())
            if body["kafka_metadata"]["offset"] == bad["offset"]:
                return body
    try:
        error = until(find_error)
        assert error["original_event"]["event_id"] == bad["event_id"]
        assert error["original_event"]["quantity"] == -5 and error["error_reason"] and error["failed_at"]
    finally:
        dlq.close()
    event("PRODUCT_RECEIVED", product, 1)
    check(product, "A", 36, 20, (36, 20))
    print("5. invalid record delivered to dlq, next record applied")

    for version, supplier in [(1, None), (2, "SUP-001"), (1, None)]:
        fields = {"product_id": sku("version"), "zone_id": "A", "quantity": 1}
        if version == 2:
            fields["supplier_id"] = supplier
        ack = submit("PRODUCT_RECEIVED", fields, version)
        row = db.execute("SELECT schema_version,supplier_id,outcome FROM processed_events WHERE event_id=%s",
                         (ack["event_id"],)).one()
        assert row == (version, supplier, "applied"), row
    assert registry("GET", f"/subjects/{TOPIC}-PRODUCT_RECEIVED/versions") == [1, 2]
    print("8. interleaved v1 and v2 receipts passed")
    event("PRODUCT_RECEIVED", sku("quorum"), 200)


def node_down():
    event("PRODUCT_SHIPPED", sku("quorum"), 50)
    check(sku("quorum"), "A", 150, 0, (150, 0))
    query = "SELECT total_available FROM inventory_by_product WHERE product_id=%s"
    for level in [ConsistencyLevel.ONE, ConsistencyLevel.QUORUM]:
        assert db.execute(SimpleStatement(query, consistency_level=level), (sku("quorum"),)).one() == (150,)
    def all_unavailable():
        try:
            db.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ALL), (sku("quorum"),))
        except Unavailable:
            return True
    until(all_unavailable)
    print("6. writes with one node down passed, ONE and QUORUM read, ALL unavailable")


def backlog():
    for i in range(12):
        submit("PRODUCT_RECEIVED", {"product_id": sku("lag"), "quantity": 1, "zone_id": "A"}, wait=False)
    def firing():
        data = requests.get("http://prometheus:9090/api/v1/alerts", timeout=5).json()["data"]
        return any(entry["labels"]["alertname"] == "WarehouseConsumerBehind" and entry["state"] == "firing"
                   for entry in data["alerts"])
    until(firing)
    print("7. lag alert firing with consumer stopped")


def recovered():
    def caught_up():
        partition = TopicPartition(TOPIC, 0)
        head = group.get_watermark_offsets(partition, timeout=5)[1]
        return group.committed([partition], timeout=5)[0].offset == head
    until(caught_up)
    check(sku("lag"), "A", 12, 0, (12, 0))
    check(sku("duplicate"), "A", 50, 0, (50, 0))
    metrics = requests.get("http://consumer:8000/metrics", timeout=10)
    metrics.raise_for_status()
    for text in ['consumer_lag{partition="0"} 0.0', 'events_processed_total{event_type="PRODUCT_RECEIVED"} 12.0',
                 'event_processing_duration_seconds_count', 'cassandra_write_errors_total']:
        assert text in metrics.text, text
    dashboard = requests.get("http://grafana:3000/api/dashboards/uid/warehouse",
                             auth=("admin", "warehouse-local"), timeout=5)
    dashboard.raise_for_status()
    assert len(dashboard.json()["dashboard"]["panels"]) >= 3
    print("7. backlog drained, metrics and dashboard verified")


try:
    {"functional": functional, "node-down": node_down, "backlog": backlog, "recovered": recovered}[case]()
finally:
    group.close()
    db.cluster.shutdown()
