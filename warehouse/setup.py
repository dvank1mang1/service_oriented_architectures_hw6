from confluent_kafka import KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

from warehouse.db import migrate
from warehouse.stream import BROKER, DLQ, TOPIC, register


def setup():
    admin = AdminClient({"bootstrap.servers": BROKER})
    for future in admin.create_topics([NewTopic(name, 1, 1) for name in (TOPIC, DLQ)]).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    register()
    migrate()


if __name__ == "__main__":
    setup()
