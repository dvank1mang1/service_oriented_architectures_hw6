import io
import json
import struct
from functools import lru_cache
from pathlib import Path

import requests
from confluent_kafka import Producer
from fastavro import schemaless_reader, schemaless_writer

BROKER = "kafka:9092"
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
REGISTRY = "http://registry:8081"


class InvalidEvent(ValueError):
    pass


def registry(method, path, **kwargs):
    response = requests.request(method, REGISTRY + path, timeout=5, **kwargs)
    response.raise_for_status()
    return response.json()


def schema_files():
    for path in sorted(Path("schemas").glob("*.avsc")):
        schema = json.loads(path.read_text())
        version = int(path.name.split(".")[1][1:])
        yield schema["name"], version, schema


def register():
    for kind, version, schema in schema_files():
        subject = f"{TOPIC}-{kind}"
        body = {"schema": json.dumps(schema), "schemaType": "AVRO"}
        registry("PUT", f"/config/{subject}", json={"compatibility": "BACKWARD"})
        if version > 1:
            check = registry("POST", f"/compatibility/subjects/{subject}/versions/{version-1}", json=body)
            if not check["is_compatible"]:
                raise RuntimeError(f"incompatible schema for {kind} v{version}")
        registry("POST", f"/subjects/{subject}/versions", json=body)


@lru_cache(maxsize=32)
def contract(kind, version):
    doc = registry("GET", f"/subjects/{TOPIC}-{kind}/versions/{version}")
    return doc["id"], json.loads(doc["schema"])


@lru_cache(maxsize=32)
def writers():
    return {contract(kind, version)[0]: (kind, version, schema)
            for kind, version, schema in schema_files()}


def encode(kind, version, record):
    schema_id, schema = contract(kind, version)
    data = io.BytesIO()
    data.write(struct.pack(">BI", 0, schema_id))
    schemaless_writer(data, schema, record, strict_allow_default=True)
    return data.getvalue()


def decode(raw):
    if not raw or len(raw) < 5 or raw[0] != 0:
        raise InvalidEvent("invalid schema registry header")
    schema_id = int.from_bytes(raw[1:5], "big")
    writer = writers().get(schema_id)
    if writer is None:
        raise InvalidEvent(f"unsupported writer schema {schema_id}")
    kind, version, schema = writer
    data = io.BytesIO(raw[5:])
    try:
        record = schemaless_reader(data, schema)
        if data.read(1):
            raise ValueError("trailing bytes")
    except (ValueError, EOFError, IndexError, OverflowError) as exc:
        raise InvalidEvent(f"invalid avro payload: {exc}") from exc
    if kind == "PRODUCT_RECEIVED" and version == 1:
        record["supplier_id"] = None
    return kind, version, record


def producer():
    return Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                     "acks": "all", "delivery.timeout.ms": 10000})


def publish(client, topic, key, value):
    result = []
    client.produce(topic, key=key, value=value,
                   on_delivery=lambda error, msg: result.append((error, msg.offset())))
    client.flush(12)
    if not result or result[0][0]:
        raise RuntimeError(f"broker delivery failed: {result}")
    return result[0][1]
