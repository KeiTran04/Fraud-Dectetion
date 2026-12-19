"""Shared plumbing: topics, Kafka clients, Postgres. Knows nothing about fraud."""
import json
import logging
import time

import psycopg
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from settings import cfg

log = logging.getLogger("common")


def _topic_partitions(name):
    """Partitions currently known for `name`, or None if the topic is missing."""
    consumer = KafkaConsumer(
        bootstrap_servers=cfg.kafka_brokers,
        client_id=f"init-{time.time_ns()}",
        request_timeout_ms=5000,
    )
    try:
        parts = consumer.partitions_for_topic(name)
        return None if parts is None else len(parts)
    finally:
        consumer.close()


def ensure_topics(names):
    """Create topics if missing; refuse an existing topic with the wrong count.

    Broker auto-create is disabled: a topic auto-created with 1 partition stuck
    forever and sent every card to one subtask. Creation is retried because
    containers start in any order; the one-shot `topics` service runs this
    before Flink subscribes.
    """
    last = None
    for _ in range(60):
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=cfg.kafka_brokers,
                client_id=f"init-{time.time_ns()}",
                request_timeout_ms=5000,
            )
            try:
                existing = set(admin.list_topics())
                missing = [
                    NewTopic(n, cfg.partitions, cfg.replication_factor)
                    for n in names if n not in existing
                ]
                if missing:
                    try:
                        admin.create_topics(missing)
                    except Exception as e:  # lost a race with another service: fine
                        log.info("create_topics: %s", e)
            finally:
                admin.close()
            break
        except Exception as e:
            last = e
            time.sleep(2)
    else:
        raise RuntimeError(f"kafka not reachable: {last}")

    deadline = time.time() + 30
    while True:
        counts = {n: _topic_partitions(n) for n in names}
        wrong = {n: c for n, c in counts.items() if c != cfg.partitions}
        if not wrong:
            return
        if time.time() >= deadline:
            raise RuntimeError(
                f"topics {wrong} do not have {cfg.partitions} partitions "
                "(delete the stale topic or reset the broker)"
            )
        time.sleep(1)


def connect_db(autocommit=False):
    """One connection with retries. Services here are low-rate; no pool needed."""
    last = None
    for _ in range(60):
        try:
            return psycopg.connect(cfg.postgres_dsn, autocommit=autocommit)
        except psycopg.OperationalError as e:
            last = e
            time.sleep(2)
    raise RuntimeError(f"postgres not reachable: {last}")


def new_consumer(group, topics, isolation="read_committed"):
    return KafkaConsumer(
        *topics,
        bootstrap_servers=cfg.kafka_brokers,
        group_id=group,
        client_id=f"{group}-{time.time_ns()}",  # unique: avoids stale-member churn
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        isolation_level=isolation,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        max_poll_interval_ms=300000,
    )


def new_producer():
    return KafkaProducer(
        bootstrap_servers=cfg.kafka_brokers,
        acks="all",
        enable_idempotence=True,
        linger_ms=20,
        batch_size=65536,
        # shortcut: no compression (kafka-python needs an extra package for lz4).
        # Add `lz4` + compression_type="lz4" if broker network traffic matters.
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
