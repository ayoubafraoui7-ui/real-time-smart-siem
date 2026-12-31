import json
from scripts.check_ingestion import inspect_logs


def test_contract_numerical_reference(tmp_path):
    f = tmp_path / "events.jsonl"
    event = dict(event_id="70e5c9d0-7c08-4697-828f-3f4938f58a51",
                 source_ip="192.0.2.9", username="demo", service="ssh",
                 timestamp="2026-12-26T00:00:00Z", produced_at="2026-12-26T00:00:01Z",
                 status="failed")
    f.write_text(json.dumps(event)+"\n{}\n"+json.dumps(event)+"\n")
    result = inspect_logs(f)
    assert result["invalid"] == result["duplicate_ids"] == result["unique_ids"] == 1
    assert result["examples"][0]["line"] == 2
    assert result["exact_top_k"] == [{"source_ip":"192.0.2.9","failure_count":2}]
    assert result["cms_mean_absolute_error"] == 0
    assert result["unique_ips_estimated"] == 1
