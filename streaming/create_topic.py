"""Idempotent Kafka topic creation, with RF=3 and 6 partitions."""
from __future__ import annotations

import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

from taxi_pipeline.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from taxi_pipeline.logging_utils import get_logger

logger = get_logger(__name__)


def create_topics(max_attempts: int = 30) -> None:
    servers = KAFKA_BOOTSTRAP_SERVERS.split(",")
    admin = None
    for attempt in range(max_attempts):
        try:
            admin = KafkaAdminClient(bootstrap_servers=servers, client_id="taxi-admin")
            break
        except KafkaError:
            logger.warning("waiting_for_kafka attempt=%s", attempt + 1)
            time.sleep(3)
    if admin is None:
        raise RuntimeError("Could not reach Kafka cluster. Check docker compose logs kafka1")
    try:
        for name, partitions in ((KAFKA_TOPIC, 6), ("taxi-trips-dlq", 3)):
            try:
                admin.create_topics([NewTopic(name, num_partitions=partitions,
                                              replication_factor=3)])
                logger.info("created_topic name=%s partitions=%s rf=3", name, partitions)
            except TopicAlreadyExistsError:
                logger.info("topic_already_exists name=%s", name)
            except KafkaError as exc:
                # Some client versions wrap an existing-topic error inside a generic KafkaError.
                if name in admin.list_topics():
                    logger.info("topic_already_exists name=%s", name)
                else:
                    raise RuntimeError(f"Could not create {name}: {exc}") from exc
        for name, expected_parts in ((KAFKA_TOPIC, 6), ("taxi-trips-dlq", 3)):
            metadata = admin.describe_topics([name])[0]
            replicas = {len(p["replicas"]) for p in metadata["partitions"]}
            if len(metadata["partitions"]) != expected_parts or replicas != {3}:
                raise RuntimeError(
                    f"Existing topic {name} does not match expected partitions={expected_parts}, "
                    f"replication_factor=3: {metadata}"
                )
            logger.info("verified_topic name=%s partitions=%s replicas=3", name, expected_parts)
    finally:
        admin.close()


if __name__ == "__main__":
    create_topics()
