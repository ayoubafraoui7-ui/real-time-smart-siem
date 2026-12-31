
import json
import sys
import os

from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent)
)

from pyflink.common import Types, Time, Duration, Configuration
from pyflink.common.restart_strategy import RestartStrategies
from flink.detectors.indexed import bucket

from pyflink.common.serialization import (
    SimpleStringSchema
)

from pyflink.common.watermark_strategy import (
    WatermarkStrategy,
    TimestampAssigner
)

from pyflink.datastream import (
    StreamExecutionEnvironment
)

from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaTopicPartition,
    KafkaSink,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema
)

from pyflink.datastream.connectors.base import (
    DeliveryGuarantee
)

from pyflink.datastream.window import (
    SlidingEventTimeWindows
)

from flink.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    INPUT_TOPIC,
    ALERTS_TOPIC,
    PREALERTS_TOPIC,
    METRICS_TOPIC,
    INVALID_TOPIC,
    KAFKA_GROUP_ID,
    WINDOW_SIZE_SECONDS,
    WINDOW_SLIDE_SECONDS,
    WATERMARK_DELAY_SECONDS,
    SOURCE_IDLE_TIMEOUT_SECONDS,
    CHECKPOINT_INTERVAL_MS,
    PARALLELISM
)

from flink.flink_preprocessing import (
    LogValidationFunction,
    INVALID_LOG_TAG
)

from flink.detectors.flink_detector import (
    SecurityDetectionFunction
)

from flink.detectors.flink_alert_manager import (
    FlinkAlertManager
)

from flink.optimized_metrics_job import (
    IncrementalMetricsFunction,
    WindowMetadataFunction
)


class EventTimestampAssigner(TimestampAssigner):

    def extract_timestamp(
        self,
        value,
        record_timestamp
    ):

        event = json.loads(value)

        return event["event_time_ms"]


def create_kafka_source(partition):
    offsets = (KafkaOffsetsInitializer.committed_offsets()
               if os.getenv("SIEM_START") == "committed"
               else KafkaOffsetsInitializer.earliest())


    return (
        KafkaSource.builder()
        .set_bootstrap_servers(
            KAFKA_BOOTSTRAP_SERVERS
        )
        .set_partitions({KafkaTopicPartition(INPUT_TOPIC, partition)})
        .set_group_id(KAFKA_GROUP_ID)
        .set_starting_offsets(offsets)
        .set_value_only_deserializer(
            SimpleStringSchema()
        )
        .build()
    )


def create_kafka_sink(topic):

    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic(topic)
        .set_value_serialization_schema(
            SimpleStringSchema()
        )
        .build()
    )

    return (
        KafkaSink.builder()
        .set_bootstrap_servers(
            KAFKA_BOOTSTRAP_SERVERS
        )
        .set_record_serializer(serializer)
        .set_delivery_guarantee(
            DeliveryGuarantee.AT_LEAST_ONCE
        )
        .build()
    )


def create_sliding_window():

    return SlidingEventTimeWindows.of(
        Time.seconds(WINDOW_SIZE_SECONDS),
        Time.seconds(WINDOW_SLIDE_SECONDS)
    )


def main():

    audit = os.getenv("SIEM_AUDIT") == "1"
    shards = int(os.getenv("SIEM_SHARDS", "16"))
    if shards < 0:
        raise ValueError("SIEM_SHARDS must be non-negative")
    config = Configuration()
    config.set_integer("python.fn-execution.bundle.time", int(os.getenv("SIEM_BUNDLE_MS", "200")))
    env = (
        StreamExecutionEnvironment
        .get_execution_environment(config)
    )

    env.set_parallelism(1)
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(20, 15000))

    env.enable_checkpointing(
        CHECKPOINT_INTERVAL_MS
    )

    env.get_config().set_auto_watermark_interval(
        1000
    )

    # A reader that multiplexes partitions can advance the watermark of a
    # lagging partition on replay. Assign event time independently before union.
    timed, rejected = [], []
    for partition in range(3):
        raw = env.from_source(create_kafka_source(partition),
                              WatermarkStrategy.no_watermarks(),
                              f"Kafka Authentication Logs P{partition}").set_parallelism(1)
        valid = raw.process(LogValidationFunction(), output_type=Types.STRING()).name(
            f"Log Validation P{partition}").set_parallelism(1)
        rejected.append(valid.get_side_output(INVALID_LOG_TAG))
        strategy = (WatermarkStrategy
                    .for_bounded_out_of_orderness(Duration.of_seconds(WATERMARK_DELAY_SECONDS))
                    .with_idleness(Duration.of_seconds(SOURCE_IDLE_TIMEOUT_SECONDS))
                    .with_timestamp_assigner(EventTimestampAssigner()))
        timed.append(valid.assign_timestamps_and_watermarks(strategy).name(
            f"Event Time P{partition}").set_parallelism(1))

    env.set_parallelism(PARALLELISM)
    rejected[0].union(*rejected[1:]).sink_to(
        create_kafka_sink(INVALID_TOPIC)).name("Invalid Logs Kafka Sink")
    event_stream = timed[0].union(*timed[1:])

    # ==========================================
    # 4. IP-BASED DETECTION
    # ==========================================

    buffered = os.getenv("SIEM_WINDOWS", "classic") == "buffered"
    if buffered:
        from flink.buffered_operator import BufferedWindows

    def detection(branch, field, name):
        keyed = event_stream.key_by(
            lambda value: bucket(json.loads(value)[field], shards), key_type=Types.STRING())
        if buffered:
            return keyed.process(BufferedWindows(branch, audit), output_type=Types.STRING()).name(name)
        return keyed.window(create_sliding_window()).process(
            SecurityDetectionFunction(branch, audit), output_type=Types.STRING()).name(name)

    ip_detections = detection("IP", "source_ip", "IP-Based Security Detection")
    user_detections = detection("USER", "username", "User-Based Security Detection")

    # 6. ALERT MANAGEMENT
    # ==========================================

    alerts = (
        ip_detections
        .union(user_detections)
        .key_by(
            lambda value: json.loads(value)[
                "alert_key"
            ],
            key_type=Types.STRING()
        )
        .process(
            FlinkAlertManager(),
            output_type=Types.STRING()
        )
        .name("Stateful Alert Management")
    )

    alerts.sink_to(
        create_kafka_sink(ALERTS_TOPIC)
    ).name("Security Alerts Kafka Sink")

    # ==========================================
    # 7. OPTIMIZED STREAMING SKETCHES
    # ==========================================

    if buffered:
        metrics = (event_stream.key_by(lambda _: "all", key_type=Types.STRING())
                   .process(BufferedWindows("METRICS"), output_type=Types.STRING())
                   .set_parallelism(1).name("Buffered Sketch Aggregation"))
    else:
        metrics = (
            event_stream
            .window_all(create_sliding_window())
            .aggregate(
                IncrementalMetricsFunction(),
                window_function=WindowMetadataFunction(),
                accumulator_type=Types.PICKLED_BYTE_ARRAY(),
                output_type=Types.STRING()
            )
            .name("Incremental Sketch Aggregation")
        )

    metrics.sink_to(
        create_kafka_sink(METRICS_TOPIC)
    ).name("Security Metrics Kafka Sink")

    # ==========================================
    early = os.getenv("SIEM_EARLY") == "1"
    if early:
        from flink.early_operator import EarlyFailures
        # A rebalance before key_by could interleave records from one Kafka
        # partition. Keep the three single-reader streams in partition order.
        provisional = (event_stream.filter(lambda value: json.loads(value)["status"] == "FAILED")
                       .set_parallelism(1).name("Failed Logins")
                       .key_by(lambda value: json.loads(value)["source_ip"], key_type=Types.STRING())
                       .process(EarlyFailures(), output_type=Types.STRING())
                       .uid("early-ip-v1").name("Provisional IP Thresholds"))
        provisional.sink_to(create_kafka_sink(PREALERTS_TOPIC)).uid(
            "early-sink-v1").name("Prealerts Kafka Sink")

    # 8. EXECUTION
    # ==========================================

    if os.getenv("SIEM_PLAN") == "1":
        Path("/opt/siem/results/partition_plan.json").write_text(env.get_execution_plan())
        return
    env.execute(
        "SIEM - Real-Time Security Pipeline" + (" + Early IP" if early else "")
    )


if __name__ == "__main__":
    main()
