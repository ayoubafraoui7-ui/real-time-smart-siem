
from flink.config import (
    REPEATED_FAILURES_THRESHOLD,
    BRUTE_FORCE_THRESHOLD,
    CRITICAL_FAILURES_THRESHOLD,
    PASSWORD_SPRAYING_THRESHOLD,
    DISTRIBUTED_ATTACK_THRESHOLD
)


class DetectionRules:

    def evaluate(self, event, window):

        alerts = []

        ip = event["source_ip"]
        username = event["username"]
        service = event["service"]

        failed_by_ip = window.get_failed_by_ip(ip)

        failure_count = len(failed_by_ip)

        if event["status"] == "FAILED":

            # Rule 1, 2 and 3:
            # Failure frequency and severity

            if failure_count >= CRITICAL_FAILURES_THRESHOLD:

                alerts.append({
                    "alert_type": "CRITICAL_BRUTE_FORCE",
                    "severity": "CRITICAL",
                    "failure_count": failure_count
                })

            elif failure_count >= BRUTE_FORCE_THRESHOLD:

                alerts.append({
                    "alert_type": "BRUTE_FORCE",
                    "severity": "HIGH",
                    "failure_count": failure_count
                })

            elif failure_count >= REPEATED_FAILURES_THRESHOLD:

                alerts.append({
                    "alert_type": "REPEATED_FAILURES",
                    "severity": "MEDIUM",
                    "failure_count": failure_count
                })

            # Rule 4: Password spraying

            targeted_users = {
                log["username"]
                for log in failed_by_ip
            }

            if len(targeted_users) >= PASSWORD_SPRAYING_THRESHOLD:

                alerts.append({
                    "alert_type": "PASSWORD_SPRAYING",
                    "severity": "HIGH",
                    "failure_count": failure_count,
                    "unique_users": len(targeted_users)
                })

            # Rule 5: Distributed attack

            failed_by_user = (
                window.get_failed_by_username(username)
            )

            distinct_ips = {
                log["source_ip"]
                for log in failed_by_user
            }

            if len(distinct_ips) >= DISTRIBUTED_ATTACK_THRESHOLD:

                alerts.append({
                    "alert_type": "DISTRIBUTED_ATTACK",
                    "severity": "HIGH",
                    "failure_count": len(failed_by_user),
                    "unique_ips": len(distinct_ips)
                })

        # Rule 6: Success after failures

        elif event["status"] == "SUCCESS":

            matching_failures = [
                log
                for log in failed_by_ip
                if log["username"] == username
                and log["service"] == service
            ]

            if len(matching_failures) >= BRUTE_FORCE_THRESHOLD:

                alerts.append({
                    "alert_type": "SUCCESS_AFTER_FAILURES",
                    "severity": "CRITICAL",
                    "failure_count": len(matching_failures)
                })

        return alerts
