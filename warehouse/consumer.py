import base64
import json
import logging
from datetime import datetime, timezone
from threading import Event, Thread

from confluent_kafka import Consumer, KafkaException
from fastapi import FastAPI, HTTPException
from prometheus_client import Counter, Histogram

from warehouse.db import connect
from warehouse.monitor import Lag, metrics
from warehouse.store import Store
from warehouse.stream import BROKER, DLQ, GROUP, TOPIC, InvalidEvent, decode, producer, publish, writers

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("warehouse")
processed = Counter("events_processed", "applied inventory events", ["event_type"])
duration = Histogram("event_processing_duration_seconds", "time handling a record")
write_errors = Counter("cassandra_write_errors", "failed cassandra write attempts")
app = FastAPI(title="warehouse consumer")
stop = Event()
assigned = Event()
session = None
lag = None


def handle(store, sender, msg):
    kind, event = "unknown", None
    try:
        kind, version, event = decode(msg.value())
        outcome = store.apply(kind, version, event, msg.offset())
    except InvalidEvent as exc:
        raw = msg.value()
        body = {"original_event": dict(event, event_type=kind) if event else None,
                "original_bytes": base64.b64encode(raw).decode() if raw is not None else None,
                "error_reason": str(exc), "error_code": "VALIDATION_ERROR",
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "kafka_metadata": {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()}}
        publish(sender, DLQ, f"{msg.partition()}:{msg.offset()}", json.dumps(body).encode())
        outcome = "dlq"
    if outcome == "applied":
        processed.labels(kind).inc()
    log.info("event_id=%s event_type=%s partition=%s offset=%s outcome=%s",
             event.get("event_id") if event else None, kind, msg.partition(), msg.offset(), outcome)


def consume():
    store = Store(session, write_errors)
    sender = producer()
    while not stop.is_set():
        reader = Consumer({"bootstrap.servers": BROKER, "group.id": GROUP,
                           "enable.auto.commit": False, "enable.auto.offset.store": False,
                           "auto.offset.reset": "earliest", "session.timeout.ms": 10000})
        try:
            reader.subscribe([TOPIC], on_assign=lambda _, parts: assigned.set(),
                             on_revoke=lambda _, parts: assigned.clear())
            while not stop.is_set():
                msg = reader.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                with duration.time():
                    handle(store, sender, msg)
                offsets = reader.commit(message=msg, asynchronous=False)
                if any(p.error for p in offsets):
                    raise RuntimeError(f"offset commit failed: {offsets}")
        except Exception:
            log.exception("processing interrupted, resuming from the committed offset")
            stop.wait(1)
        finally:
            assigned.clear()
            reader.close()


@app.on_event("startup")
def start():
    global session, lag, worker
    session = connect()
    writers()
    lag = Lag()
    worker = Thread(target=consume, daemon=True)
    worker.start()


@app.on_event("shutdown")
def shutdown():
    stop.set()
    worker.join(timeout=20)
    session.cluster.shutdown()


@app.get("/health")
def health():
    try:
        if not worker.is_alive() or not assigned.is_set():
            raise RuntimeError("waiting for kafka assignment")
        lag.update()
        session.execute("SELECT total_available FROM inventory_by_product WHERE product_id='health-probe'", timeout=3)
    except Exception as exc:
        raise HTTPException(503, "consumer or its dependencies unavailable") from exc
    return {"status": "ok"}


@app.get("/metrics")
def stats():
    return metrics(lag)
