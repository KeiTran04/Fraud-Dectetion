"""Job1 — the critical path.

Kafka `transactions` -> event time -> keyBy(card_id) -> R1 + R2 -> Kafka
`fraud.alerts`, exactly-once.

Rule logic lives in `rules/` as plain Python; this file only wires Flink.
Three deliberate deviations from the spec, all to avoid losing alerts:

* late records are compared against the watermark before they reach a rule (an
  event-time KeyedProcessFunction does not drop them by itself) and leave on a
  side output flagged `LATE_DATA` instead of being scored;
* the watermark advances on the Kafka record timestamp (PyFlink 1.18 ignores a
  Python timestamp assigner on `from_source`); the generator sets that timestamp
  from `transaction_time`, and the rules score the same `transaction_time`;
* `with_idleness` is set so one quiet partition cannot stall the watermark.

`shortcut:` one JVM MiniCluster in a container instead of JM + TM. Same job
code; switch to a session cluster when you need more than one machine.
"""
import json
import logging
import time

from pyflink.common import Configuration, Duration, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

from jobs.checkpoints import latest_checkpoint
from jobs.events import is_late, parse_transaction
from rules import R1SmallToLarge, R2Velocity, RULE_LATE, build_alert
from settings import cfg

log = logging.getLogger("fraud-job")
KAFKA_JAR = "file:///opt/flink-jars/flink-sql-connector-kafka-3.2.0-1.18.jar"
LATE_TAG = OutputTag("late", Types.PICKLED_BYTE_ARRAY())


class Detector(KeyedProcessFunction):
    """Runs both rules for one card. State is a pickled dict of the two
    rule states, so the rules themselves stay plain Python."""

    def __init__(self, r1: dict, r2: dict, ttl_hours: int):
        self.r1_params, self.r2_params, self.ttl_hours = r1, r2, ttl_hours
        self.state = None

    def open(self, runtime_context):
        desc = ValueStateDescriptor("rules", Types.PICKLED_BYTE_ARRAY())
        desc.enable_time_to_live(
            StateTtlConfig.new_builder(Time.hours(self.ttl_hours))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .build()
        )
        self.state = runtime_context.get_state(desc)
        self.r1 = R1SmallToLarge(**self.r1_params)
        self.r2 = R2Velocity(**self.r2_params)

    def process_element(self, txn, ctx):
        if is_late(ctx.timestamp(), ctx.timer_service().current_watermark()):
            yield LATE_TAG, txn
            return

        txn["detected_at_ms"] = int(time.time() * 1000)
        state = self.state.value() or {"r1": {}, "r2": {}}
        alerts = [self.r1.on_event(txn, state["r1"]), self.r2.on_event(txn, state["r2"])]
        self.state.update(state)
        for alert in alerts:
            if alert is not None:
                yield alert


def late_alert(txn):
    return build_alert(
        txn, RULE_LATE, 0.0, ["arrived_after_watermark"], txn["ts_ms"],
        int(time.time() * 1000),
    )


def configure(config):
    """Wire checkpoint storage, state backend, REST and metrics reporters."""
    config.set_string("state.checkpoints.dir", cfg.checkpoint_dir)
    config.set_string("execution.checkpointing.interval", f"{cfg.checkpoint_ms} ms")
    config.set_string("execution.checkpointing.mode", "EXACTLY_ONCE")
    config.set_string("execution.checkpointing.timeout", "60000 ms")
    config.set_string("execution.checkpointing.min-pause", "1000 ms")
    config.set_string("execution.checkpointing.max-concurrent-checkpoints", "1")
    # 3, not 0: one slow S3 write must not kill a job that is otherwise fine
    config.set_string("execution.checkpointing.tolerable-failed-checkpoints", "3")
    config.set_string("state.backend.type", cfg.state_backend)
    if cfg.state_backend == "rocksdb":
        config.set_string("state.backend.incremental", "true")
        # RocksDB memtables are sized from managed memory. The MiniCluster
        # default is only a few MB, so RocksDB flushes constantly (see WARN).
        config.set_string("taskmanager.memory.managed.size", "512mb")
    if cfg.checkpoint_dir.startswith("s3://"):
        config.set_string("s3.endpoint", cfg.minio_endpoint)
        config.set_string("s3.path.style.access", "true")
        config.set_string("s3.access-key", cfg.minio_access_key)
        config.set_string("s3.secret-key", cfg.minio_secret_key)
    config.set_string("rest.bind-port", str(cfg.rest_port))
    config.set_string("rest.bind-address", "0.0.0.0")
    config.set_string(
        "metrics.reporter.prom.factory.class",
        "org.apache.flink.metrics.prometheus.PrometheusReporterFactory",
    )
    config.set_string("metrics.reporter.prom.port", "9249")
    if cfg.restore_checkpoint and (
        restore := latest_checkpoint(cfg.checkpoint_dir, attempts=30, retry_delay=2)
    ):
        log.info("restoring from %s", restore)
        config.set_string("execution.savepoint.path", restore)


def initialize_filesystems(config):
    """PyFlink's local executor never calls FileSystem.initialize, so S3 would
    fall back to an empty config (no credentials/endpoint). Initialize it here
    with the same Configuration the job uses."""
    from pyflink.java_gateway import get_gateway

    get_gateway().jvm.org.apache.flink.core.fs.FileSystem.initialize(
        config._j_configuration
    )


def main():
    config = Configuration()
    configure(config)
    initialize_filesystems(config)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.add_jars(KAFKA_JAR)
    env.set_parallelism(cfg.parallelism)

    watermark = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(cfg.watermark_sec))
        .with_idleness(Duration.of_seconds(30))
    )
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(cfg.kafka_brokers)
        .set_topics(cfg.topic_transactions)
        .set_group_id("fraud-job")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    txns = (
        env.from_source(source, watermark, "transactions")
        .map(parse_transaction)
        .filter(lambda txn: txn is not None)
    )

    alerts = txns.key_by(lambda txn: txn["card_id"], key_type=Types.STRING()).process(
        Detector(
            dict(
                small_max=cfg.r1_small_max,
                large_min=cfg.r1_large_min,
                window_s=cfg.r1_window_s,
                risk=cfg.r1_risk,
            ),
            dict(
                max_count=cfg.r2_max_count,
                window_s=cfg.r2_window_s,
                refire_s=cfg.r2_refire_s,
                base_risk=cfg.r2_base_risk,
                max_risk=cfg.r2_max_risk,
            ),
            cfg.state_ttl_hours,
        ),
        output_type=Types.PICKLED_BYTE_ARRAY(),
    )

    # One sink for both branches: late records ride the same transaction, so
    # exactly-once still holds end to end.
    stream = alerts.union(
        alerts.get_side_output(LATE_TAG).map(late_alert, output_type=Types.PICKLED_BYTE_ARRAY())
    )

    # No Kafka key: PyFlink only accepts Java-backed serialization schemas, so a
    # per-record key would need a Java serde. Nothing downstream needs per-card
    # order: the blocker is idempotent on alert_id.
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(cfg.kafka_brokers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(cfg.topic_alerts)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .set_transactional_id_prefix("fraud-job")
        # long enough that a slow checkpoint does not abort the transaction
        .set_property("transaction.timeout.ms", "600000")
        .build()
    )
    stream.map(json.dumps, output_type=Types.STRING()).sink_to(sink).name("alerts")

    env.execute("fraud-job")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
