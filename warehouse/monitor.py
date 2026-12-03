from threading import Lock

from confluent_kafka import Consumer, TopicPartition
from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest

from warehouse.stream import BROKER, GROUP, TOPIC


class Lag:
    def __init__(self):
        self.client = Consumer({"bootstrap.servers": BROKER, "group.id": GROUP, "enable.auto.commit": False})
        self.lock = Lock()
        self.gauge = Gauge("consumer_lag", "unread records in the group", ["partition"])

    def update(self):
        with self.lock:
            meta = self.client.list_topics(TOPIC, timeout=3).topics[TOPIC]
            if meta.error:
                raise RuntimeError(str(meta.error))
            parts = [TopicPartition(TOPIC, p) for p in meta.partitions]
            for part in self.client.committed(parts, timeout=3):
                if part.error:
                    raise RuntimeError(str(part.error))
                low, high = self.client.get_watermark_offsets(part, timeout=3)
                self.gauge.labels(str(part.partition)).set(max(0, high - max(low, part.offset)))


def metrics(lag):
    lag.update()
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


app = FastAPI(title="warehouse lag observer")
observer = None


@app.on_event("startup")
def start():
    global observer
    observer = Lag()


@app.get("/metrics")
def observe():
    return metrics(observer)
