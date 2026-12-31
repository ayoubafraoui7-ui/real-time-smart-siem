
import json

from datetime import datetime, timezone

from pyflink.common import Types
from pyflink.datastream import OutputTag
from pyflink.datastream.functions import ProcessFunction

from flink.preprocessing import validate_log


INVALID_LOG_TAG = OutputTag(
    "invalid-logs",
    Types.STRING()
)


class LogValidationFunction(ProcessFunction):

    def process_element(self, value, ctx):

        event, error = validate_log(value)

        if event is None:

            invalid_log = {
                "raw_log": value,
                "error": str(error),
                "rejected_at": datetime.now(
                    timezone.utc
                ).isoformat(),
                "status": "INVALID"
            }

            yield INVALID_LOG_TAG, json.dumps(
                invalid_log
            )

        else:

            yield json.dumps(event)
