"""Shared plumbing: topics, Kafka clients, Postgres. Knows nothing about fraud."""
import json
import logging
import time

import psycopg
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from settings import cfg

log = logging.getLogger("common")


def ensure_topics(names):
    """Create topics if missing. Retries because containers start in any order."""
    last = None
    for _ in range(60):
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=cfg.kafka_brokers,
                client_id=f"init-{time.time_ns()}",
                request_timeout_ms=5000,
            )
            existing = set(admin.list_topics())
            missing = [NewTopic(n, cfg.partitions, 1) for n in names if n not in existing]
            if missing:
                try:
                    admin.create_topics(missing)
                except Exception as e:  # lost a race with another service: fine
                    log.info("create_topics: %s", e)
            admin.close()
            return
        except Exception as e:
            last = e
            time.sleep(2)
    raise RuntimeError(f"kafka not reachable: {last}")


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
