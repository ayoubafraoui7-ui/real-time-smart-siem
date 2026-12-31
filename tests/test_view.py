import sqlite3

import pytest

from scripts.idempotent_view import project


def test_replay_and_conflicting_metrics():
    db = sqlite3.connect(":memory:")
    report = dict(run="demo", alerts=[dict(alert_id="a", detected_at=t) for t in ["02", "01"]],
                  windows={"60000": dict(observed=[[3,2,1], [3,2,1]])})
    assert project(db, report) == project(db, report) == {"alerts":1, "counters":1}
    assert db.execute("SELECT detected_at FROM alerts").fetchone()[0] == "01"
    report["windows"]["60000"]["observed"].append([5,3,2])
    with pytest.raises(ValueError):
        project(db, report)
    assert db.execute("SELECT total FROM counters").fetchone()[0] == 3
