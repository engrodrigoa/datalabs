"""
Kafka access for the lab (ADR 0023): every producer, consumer and topic goes through here, like S3 through
s3_client. Configuration comes from env_loader (KAFKA_BOOTSTRAP_SERVERS, NFE_TOPIC, NFE_DLQ_TOPIC).

Topics are created by the code that owns them (ensure_topics, idempotent) and the broker runs with
auto.create.topics.enable=false: a typo in a topic name fails loudly instead of creating an empty topic nobody reads.
"""
from __future__ import annotations

from pipelines.commons.env_loader import KAFKA_BOOTSTRAP_SERVERS, NFE_DLQ_TOPIC, NFE_TOPIC

# partitions per topic. The NF-e access key is the message key, so every version of one note lands in the same
# partition and keeps its order; 3 partitions let up to 3 consumers of the group share the work.
TOPICS = {NFE_TOPIC: 3, NFE_DLQ_TOPIC: 1}


def producer_config(bootstrap: str | None = None) -> dict:
    return {
        "bootstrap.servers": bootstrap or KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",                    # the broker has the message before produce() reports success
        "enable.idempotence": True,       # a producer retry never writes the same message twice
        "linger.ms": 20,
    }


def consumer_config(group: str, bootstrap: str | None = None) -> dict:
    return {
        "bootstrap.servers": bootstrap or KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group,
        "enable.auto.commit": False,      # offsets are committed by hand, AFTER the bronze commit (ADR 0023)
        "auto.offset.reset": "earliest",  # a new group reads the topic from the start
    }


def ensure_topics(bootstrap: str | None = None, topics: dict[str, int] | None = None, timeout: float = 30) -> list[str]:
    """Create the missing topics (replication 1: one broker). Returns the names created; existing ones are kept."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    topics = topics or TOPICS
    admin = AdminClient({"bootstrap.servers": bootstrap or KAFKA_BOOTSTRAP_SERVERS})
    futures = admin.create_topics([NewTopic(name, num_partitions=n, replication_factor=1) for name, n in topics.items()],
                                  request_timeout=timeout)
    created = []
    for name, future in futures.items():
        try:
            future.result(timeout=timeout)
            created.append(name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    return created
