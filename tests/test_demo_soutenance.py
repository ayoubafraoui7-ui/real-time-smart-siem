from unittest.mock import Mock
import json
import pytest
from scripts import demo_soutenance as demo


def test_live_simulated(tmp_path, monkeypatch):
    monkeypatch.setattr(demo, "ROOT", tmp_path)
    monkeypatch.setattr(demo, "R", tmp_path)
    monkeypatch.setattr(demo.shutil, "which", lambda _: "pwsh")
    monkeypatch.setattr(demo, "get", lambda p: {"jobs":[{"state":"RUNNING","jid":"abc"}],
                                              "vertices":[{"name":"Buffered Sketch Aggregation"},
                                                          {"name":"Provisional IP Thresholds"}]})
    monkeypatch.setattr(demo, "watch_alerts", lambda: Mock(poll=lambda **kw:{}))
    monkeypatch.setattr(demo.subprocess, "check_output",
                        lambda *a, **kw: "file:/opt/siem/savepoints/savepoint-abc-001")
    monkeypatch.setattr(demo.time, "sleep", lambda _: None)
    monkeypatch.setattr(demo, "outputs", lambda: [])
    analyze = Mock()
    monkeypatch.setattr(demo, "analyze", analyze)
    calls = []

    def start(cmd, **kw):
        calls.append(cmd)
        if cmd[0] == "pwsh":
            (tmp_path/f"{calls[0][2]}_fault.json").write_text("{}")
            return Mock(wait=lambda: 0)
        kw["stdout"].write("Run ID: abc123\n")
        times = iter([0,80,None])

        def poll():
            t = next(times)
            if t is None:
                return 0
            with (tmp_path/f"{cmd[2]}.jsonl").open("a") as f:
                print(json.dumps(dict(time=t, job="abc", counts=dict(restored=0), lag=[0,0,0],
                                      end=[t], vertices={}, checkpoint=None)), file=f)
        return Mock(poll=poll, returncode=0)

    monkeypatch.setattr(demo.subprocess, "Popen", start)
    with pytest.raises(SystemExit, match="Sauvegarde"):
        demo.live()
    assert not calls
    save = tmp_path/"savepoints"/"savepoint-abc-001"
    save.mkdir(parents=True)
    (save/"_metadata").touch()
    label = demo.live()
    assert len(calls) == 2 and "measure_failure.ps1" in calls[1][-1]
    assert "-Manual" in calls[1][-1]
    analyze.assert_called_once_with(label,"abc123",[])
