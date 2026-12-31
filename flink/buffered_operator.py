"""One checkpointed record per input per branch, shared across sliding windows."""
import json
from types import SimpleNamespace

from pyflink.common import Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ListStateDescriptor

from flink.window_buffer import SIZE, open_ends, split_window
from flink.detectors.flink_detector import SecurityDetectionFunction
from flink.optimized_aggregator import OptimizedAggregator
from flink.optimized_metrics_job import WindowMetadataFunction


class BufferedWindows(KeyedProcessFunction):
    def __init__(self, branch, audit=False):
        self.branch = branch
        self.output = (WindowMetadataFunction() if branch == "METRICS"
                       else SecurityDetectionFunction(branch, audit))

    def open(self, runtime_context):
        self.buffer = runtime_context.get_list_state(
            ListStateDescriptor("records-v1", Types.PICKLED_BYTE_ARRAY()))
        # Only an optimization. On recovery Flink restores registered timers.
        self.scheduled = set()

    def process_element(self, value, ctx):
        ts = ctx.timestamp()
        service = ctx.timer_service()
        ends = open_ends(ts, service.current_watermark())
        if not ends:
            return []
        if self.branch == "METRICS":
            e = json.loads(value)
            self.buffer.add((ts, e["source_ip"], e["status"]))
        else:
            self.buffer.add((ts, value))
        key = ctx.get_current_key()
        token = (key, ends)
        if token not in self.scheduled:
            for end in ends:
                service.register_event_time_timer(end - 1)
            if len(self.scheduled) >= 512:
                self.scheduled.clear()
            self.scheduled.add(token)
        return []

    def on_timer(self, timestamp, ctx):
        end = timestamp + 1
        active, keep = split_window(self.buffer.get(), end)
        if keep:
            self.buffer.update(keep)
        else:
            self.buffer.clear()
        if not active:
            return
        window = SimpleNamespace(start=end-SIZE, end=end)
        view = SimpleNamespace(window=lambda: window)
        if self.branch == "METRICS":
            acc = OptimizedAggregator()
            for _, ip, status in active:
                acc.update({"source_ip": ip, "status": status})
            yield from self.output.process(view, [json.dumps(acc.get_metrics())])
        else:
            yield from self.output.process(ctx.get_current_key(), view,
                                           (value for _, value in active))
