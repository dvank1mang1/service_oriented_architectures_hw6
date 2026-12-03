from datetime import datetime, timezone
from uuid import uuid4

import requests
from fastapi import Body, FastAPI, HTTPException, Query
from fastavro.validation import ValidationError

from warehouse.stream import TOPIC, encode, producer, publish, schema_files

app = FastAPI(title="warehouse events")
client = producer()
versions = {(kind, version) for kind, version, _ in schema_files()}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/events/{kind}", status_code=202)
def send(kind: str, payload: dict = Body(...), version: int = Query(1, ge=1)):
    if (kind, version) not in versions:
        raise HTTPException(422, "unknown event type or version")
    record = dict(payload)
    record.setdefault("event_id", str(uuid4()))
    record.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    try:
        raw = encode(kind, version, record)
    except (ValueError, TypeError, KeyError, OverflowError, ValidationError) as exc:
        raise HTTPException(422, str(exc)) from exc
    except requests.RequestException as exc:
        raise HTTPException(503, "schema registry unavailable") from exc
    try:
        offset = publish(client, TOPIC, "warehouse", raw)
    except Exception as exc:
        raise HTTPException(503, "broker unavailable") from exc
    return {"event_id": record["event_id"], "offset": offset}
