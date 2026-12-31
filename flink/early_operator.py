import json
from pyflink.common import Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from flink.detectors.early import advance


class EarlyFailures(KeyedProcessFunction):
    def open(self, runtime_context):
        self.ip = runtime_context.get_state(
            ValueStateDescriptor("provisional-ip-v1", Types.PICKLED_BYTE_ARRAY()))

    def process_element(self, value, ctx):
        timer = ctx.timer_service()
        previous = self.ip.value()
        state, alerts = advance(previous, json.loads(value), timer.current_watermark())
        if state is previous:
            return
        if not previous or previous[2] != state[2]:
            if previous:
                timer.delete_event_time_timer(previous[2])
            timer.register_event_time_timer(state[2])
        self.ip.update(state)
        for alert in alerts:
            yield json.dumps(alert)

    def on_timer(self, timestamp, ctx):
        current = self.ip.value()
        if current and current[2] <= timestamp:
            self.ip.clear()
        return []
