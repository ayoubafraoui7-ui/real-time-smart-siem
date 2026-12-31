
import json
import sys

from pathlib import Path
from datetime import datetime, timezone

sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent)
)

from pyflink.common import Types, Time, Duration

from pyflink.common.watermark_strategy import (
    WatermarkStrategy,
    TimestampAssigner
)

from pyflink.datastream import StreamExecutionEnvironment

from pyflink.datastream.functions import (
    AggregateFunction,
    ProcessAllWindowFunction
)

from pyflink.datastream.window import (
    SlidingEventTimeWindows
)

from flink.preprocessing import validate_log

from flink.optimized_aggregator import OptimizedAggregator

from flink.config import (
    WINDOW_SIZE_SECONDS,
    WINDOW_SLIDE_SECONDS,
    WATERMARK_DELAY_SECONDS,
    PARALLELISM
)


BASE_DIR = Path(__file__).resolve().parent.parent

LOG_FILE = (
    BASE_DIR
    / "data"
    / "synthetic"
    / "security_scenarios.jsonl"
)


class EventTimestampAssigner(TimestampAssigner):

    def extract_timestamp(self, value, record_timestamp):

        return json.loads(value)["event_time_ms"]


def preprocess(raw_log):

    event, error = validate_log(raw_log)

    if event is not None:

        yield json.dumps(event)


class IncrementalMetricsFunction(AggregateFunction):

    def create_accumulator(self):

        return OptimizedAggregator()

    def add(self, value, accumulator):

        event = json.loads(value)

        accumulator.update(event)

        return accumulator

    def get_result(self, accumulator):

        return json.dumps(
            accumulator.get_metrics()
        )

    def merge(self, accumulator_a, accumulator_b):

        raise NotImplementedError(
            "Merging is not supported by this version"
        )


class WindowMetadataFunction(ProcessAllWindowFunction):

    def process(self, context, elements):

        for element in elements:

            metrics = json.loads(element)

            window_start = context.window().start
            window_end = context.window().end

            metrics["metric_type"] = (
                "OPTIMIZED_WINDOW_METRICS"
            )

            metrics["window_start_ms"] = window_start
            metrics["window_end_ms"] = window_end

            metrics["window_start"] = datetime.fromtimestamp(
                window_start / 1000,
                tz=timezone.utc
            ).isoformat()

            metrics["window_end"] = datetime.fromtimestamp(
                window_end / 1000,
                tz=timezone.utc
            ).isoformat()

            metrics["window_seconds"] = WINDOW_SIZE_SECONDS

            metrics["slide_seconds"] = WINDOW_SLIDE_SECONDS

            metrics["generated_at"] = datetime.now(
                timezone.utc
            ).isoformat()

            yield json.dumps(metrics)


def main():

    env = (
        StreamExecutionEnvironment
        .get_execution_environment()
    )

    env.set_parallelism(PARALLELISM)

    env.get_config().set_auto_watermark_interval(1000)

    with open(LOG_FILE, "r", encoding="utf-8") as file:

        logs = [
            line.strip()
            for line in file
            if line.strip()
        ]

    source = env.from_collection(
        collection=logs,
        type_info=Types.STRING()
    )

    valid_stream = source.flat_map(
        preprocess,
        output_type=Types.STRING()
    )

    watermark_strategy = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(
            Duration.of_seconds(
                WATERMARK_DELAY_SECONDS
            )
        )
        .with_timestamp_assigner(
            EventTimestampAssigner()
        )
    )

    timed_stream = (
        valid_stream
        .assign_timestamps_and_watermarks(
            watermark_strategy
        )
    )

    metrics_stream = (
        timed_stream
        .window_all(
            SlidingEventTimeWindows.of(
                Time.seconds(WINDOW_SIZE_SECONDS),
                Time.seconds(WINDOW_SLIDE_SECONDS)
            )
        )
        .aggregate(
            IncrementalMetricsFunction(),
            window_function=WindowMetadataFunction(),
            accumulator_type=Types.PICKLED_BYTE_ARRAY(),
            output_type=Types.STRING()
        )
    )

    metrics_stream.print()

    env.execute("SIEM - Optimized Incremental Sketches")


if __name__ == "__main__":
    main()
