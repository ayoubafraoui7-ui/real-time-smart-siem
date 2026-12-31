import csv
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

from kafka.errors import KafkaError

ROOT_DIR = Path(__file__).resolve().parent.parent
PRODUCER_DIR = ROOT_DIR / "producer"
if str(PRODUCER_DIR) not in sys.path:
    sys.path.insert(0, str(PRODUCER_DIR))

import kafka_producer  # noqa: E402
import log_generator  # noqa: E402
import replay_cic  # noqa: E402
import scenarios  # noqa: E402
import validator  # noqa: E402


class TestLogGeneratorAndValidator(unittest.TestCase):
    def test_generated_event_matches_contract(self):
        for _ in range(50):
            event = log_generator.generate_event()
            is_valid, errors = validator.validate_event(event)
            self.assertTrue(is_valid, f"Invalid event: {errors} -> {event}")
            self.assertEqual(set(event.keys()), set(validator.REQUIRED_FIELDS))
            self.assertIn(event["status"], {"SUCCESS", "FAILED"})
            self.assertIn(event["service"], {"SSH", "WEB", "FTP", "VPN"})

    def test_generate_batch_configurable_count(self):
        batch = log_generator.generate_batch(100, invalid_ratio=0.0, late_ratio=0.0)
        self.assertEqual(len(batch), 100)
        for event in batch:
            is_valid, errors = validator.validate_event(event)
            self.assertTrue(is_valid, f"Unexpected invalid event: {errors}")

    def test_event_stream_respects_max_events(self):
        items = list(
            log_generator.event_stream(
                rate=0, max_events=25, invalid_ratio=0.2, late_ratio=0.2
            )
        )
        self.assertEqual(len(items), 25)
        for event, kind in items:
            self.assertIsInstance(event, dict)
            self.assertIn(kind, {"normal", "invalid", "late"})


class TestScenarios(unittest.TestCase):
    def test_brute_force(self):
        events = scenarios.brute_force()
        self.assertEqual(len(events), 5)
        self.assertEqual({e["source_ip"] for e in events}, {"192.168.1.100"})
        self.assertEqual({e["status"] for e in events}, {"FAILED"})
        for e in events:
            self.assertTrue(validator.validate_event(e)[0])

    def test_multiple_accounts(self):
        events = scenarios.multiple_accounts()
        self.assertGreaterEqual(len({e["username"] for e in events}), 5)
        self.assertEqual(len({e["source_ip"] for e in events}), 1)
        self.assertEqual({e["status"] for e in events}, {"FAILED"})

    def test_multiple_ips(self):
        events = scenarios.multiple_ips()
        self.assertGreaterEqual(len({e["source_ip"] for e in events}), 5)
        self.assertEqual(len({e["username"] for e in events}), 1)
        self.assertEqual({e["status"] for e in events}, {"FAILED"})

    def test_success_after_failures(self):
        events = scenarios.success_after_failures()
        self.assertEqual([e["status"] for e in events], ["FAILED"] * 5 + ["SUCCESS"])
        self.assertLess(events[-2]["timestamp"], events[-1]["timestamp"])
        self.assertEqual(len(scenarios.success_after_failures(failures=3)), 4)
        self.assertEqual(len({e["source_ip"] for e in events}), 1)

    def test_late_events(self):
        events = scenarios.late_events(count=3, delay_seconds=120)
        self.assertEqual(len(events), 3)
        for e in events:
            self.assertTrue(validator.validate_event(e)[0])
            ts = datetime.strptime(e["timestamp"], "%Y-%m-%dT%H:%M:%S.%fZ")
            produced = datetime.strptime(e["produced_at"], "%Y-%m-%dT%H:%M:%S.%fZ")
            self.assertGreaterEqual((produced - ts).total_seconds(), 119)

    def test_invalid_logs_fail_validation(self):
        events = scenarios.invalid_logs()
        self.assertGreaterEqual(len(events), 4)
        for e in events:
            is_valid, errors = validator.validate_event(e)
            self.assertFalse(is_valid, f"Expected invalid event to fail: {e}")
            self.assertTrue(len(errors) > 0)

    def test_all_scenarios_registered(self):
        expected = {
            "normal",
            "occasional_failure",
            "brute_force",
            "multiple_accounts",
            "multiple_ips",
            "success_after_failures",
            "invalid_logs",
            "late_events",
        }
        self.assertEqual(set(scenarios.SCENARIOS.keys()), expected)
        self.assertGreater(len(scenarios.get_all_scenario_events()), 20)


class TestKafkaProducer(unittest.TestCase):
    def test_send_event_uses_source_ip_as_key(self):
        mock_producer = MagicMock()
        mock_metadata = MagicMock(topic="auth-logs", partition=1, offset=42)
        mock_producer.send.return_value.get.return_value = mock_metadata

        event = log_generator.generate_event()
        result = kafka_producer.send_event(mock_producer, event, verbose=False)

        self.assertTrue(result)
        mock_producer.send.assert_called_once_with(
            "auth-logs", key=event["source_ip"], value=event
        )

    def test_send_invalid_event_missing_source_ip_does_not_crash(self):
        mock_producer = MagicMock()
        mock_metadata = MagicMock(topic="auth-logs", partition=0, offset=1)
        mock_producer.send.return_value.get.return_value = mock_metadata

        missing_ip_event = {
            "event_id": "invalid-event",
            "status": "FAILED",
            "service": "SSH",
        }
        result = kafka_producer.send_event(
            mock_producer, missing_ip_event, verbose=False
        )
        self.assertTrue(result)
        mock_producer.send.assert_called_once_with(
            "auth-logs", key=None, value=missing_ip_event
        )

    def test_send_event_handles_kafka_error(self):
        mock_producer = MagicMock()
        mock_producer.send.side_effect = KafkaError("Broker unavailable")

        event = log_generator.generate_event()
        result = kafka_producer.send_event(mock_producer, event, verbose=False)
        self.assertFalse(result)


class TestReplayCicIds2017(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.csv_path = Path(self.tmp_dir.name) / "sample_cic.csv"
        headers = [
            " Destination Port",
            " Flow Duration",
            " Total Fwd Packets",
            " Total Backward Packets",
            "Flow Bytes/s",
            " Flow Packets/s",
            " Label",
        ]
        rows = [
            ["80", "12000", "5", "4", "1234.5", "inf", "BENIGN"],
            ["22", "55000", "12", "10", "NaN", "400.0", "SSH-Patator"],
            ["443", "8000", "3", "2", "500.0", "625.0", "BENIGN"],
            ["21", "90000", "20", "18", "200.0", "422.2", "FTP-Patator"],
        ]
        with self.csv_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(headers)
            writer.writerows(rows)

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_summarize_csv(self):
        summary = replay_cic.summarize_csv(self.csv_path)
        self.assertEqual(summary["rows"], 4)
        self.assertEqual(summary["labels"]["BENIGN"], 2)
        self.assertEqual(summary["labels"]["SSH-Patator"], 1)
        self.assertEqual(summary["labels"]["FTP-Patator"], 1)
        self.assertIn("Destination Port", summary["columns"])

    def test_create_sample_csv_balanced(self):
        out_path = Path(self.tmp_dir.name) / "balanced.csv"
        total, benign, attack = replay_cic.create_sample_csv(
            self.csv_path, out_path, sample_size=2
        )
        self.assertEqual(total, 2)
        self.assertEqual(benign, 1)
        self.assertEqual(attack, 1)
        self.assertTrue(out_path.exists())

    def test_row_to_flow_event_distinct_schema_and_nan_handling(self):
        with self.csv_path.open("r", encoding="utf-8", newline="") as fh:
            rows = [replay_cic.normalize_row(r) for r in csv.DictReader(fh)]

        benign_ev = replay_cic.row_to_flow_event(rows[0])
        attack_ev = replay_cic.row_to_flow_event(rows[1])

        self.assertEqual(benign_ev["dataset"], "CIC-IDS2017")
        self.assertFalse(benign_ev["is_attack"])
        self.assertIsNone(benign_ev["flow_packets_per_s"])

        self.assertTrue(attack_ev["is_attack"])
        self.assertIsNone(attack_ev["flow_bytes_per_s"])
        self.assertEqual(attack_ev["destination_port"], 22)
        self.assertNotIn("username", attack_ev)


if __name__ == "__main__":
    unittest.main()
