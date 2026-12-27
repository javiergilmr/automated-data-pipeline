import shutil

import pytest
from conftest import small_config

from adp import automation
from adp.delivery import Workspace
from adp.pipeline import Pipeline


@pytest.fixture
def cycle(tmp_path):
    history = tmp_path / "runs.json"

    def run(config=None):
        return automation.run_cycle(config or small_config(), Workspace(tmp_path / "ws"),
                                    history, full_until="2025-01-10")

    run.history = lambda: automation.read_history(history)
    run.workspace = tmp_path / "ws"
    return run


def test_first_run_is_a_full_load_and_then_one_day_at_a_time(cycle):
    runs = [cycle(), cycle(), cycle()]
    assert [r["mode"] for r in runs] == ["full", "incremental", "incremental"]
    assert [r["through"] for r in runs] == ["2025-01-10", "2025-01-11", "2025-01-12"]
    assert all(r["status"] == "ok" and r["wrong"] == 0 and r["rows"] > 0 for r in runs)
    assert cycle.history() == runs


def test_rejected_batches_are_retried_without_help(cycle):
    config = small_config(inject=[{"date": "2025-01-11", "source": "pos",
                                   "fault": "missing_file"}])
    cycle(config)
    run = cycle(config)
    assert (run["rejected"], run["status"], run["wrong"]) == (1, "ok", 0)


def test_a_lost_workspace_resumes_where_history_stopped(cycle):
    cycle()
    cycle()
    shutil.rmtree(cycle.workspace)
    run = cycle()
    assert (run["mode"], run["through"], run["status"]) == ("rebuild", "2025-01-12", "ok")


def test_a_failed_run_is_recorded(cycle, monkeypatch):
    def broken(self, *args):
        raise OSError("disk full at /secret/path")

    monkeypatch.setattr(Pipeline, "load_files", broken)
    with pytest.raises(OSError):
        cycle()
    [record] = cycle.history()
    assert (record["status"], record["error"]) == ("failed", "OSError")
    assert "secret" not in str(record)
