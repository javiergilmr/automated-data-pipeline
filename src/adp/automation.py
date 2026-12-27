"""One unattended pipeline cycle: deliver, load, retry rejected batches, reconcile, record."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path

from .api import local_api
from .config import Config
from .delivery import Generator, Workspace
from .pipeline import Pipeline
from .quality import failures, run_checks
from .reconcile import reconcile
from .report import mismatches

KEEP = 90  # runs kept in the history file


def read_history(path: Path) -> list[dict]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else []


def run_cycle(config: Config, workspace: Workspace, history_file: Path, dsn: str | None = None,
              trigger: str = "manual", full_until: str = "2025-02-25",
              grain: str | None = None) -> dict:
    """Run one cycle and append its record to the history, whether it succeeds or not."""
    started = time.monotonic()
    history = read_history(history_file)
    record = {"at": datetime.now(UTC).isoformat(timespec="seconds"), "trigger": trigger,
              "status": "failed"}
    try:
        _cycle(config, workspace, dsn, history, full_until, grain, record)
    except Exception as error:
        # The history is published: keep the type only, messages may name hosts or paths.
        record["error"] = type(error).__name__
        raise
    finally:
        record["seconds"] = round(time.monotonic() - started, 1)
        history_file.parent.mkdir(parents=True, exist_ok=True)
        history_file.write_text(json.dumps([*history, record][-KEEP:], indent=1) + "\n",
                                encoding="utf-8", newline="\n")
    return record


def _cycle(config, workspace, dsn, history, full_until, grain, record) -> None:
    generator = Generator(config, workspace, dsn)
    state = generator.state()
    reached = next((r["through"] for r in reversed(history) if r["status"] == "ok"), None)
    if state.last_day >= 0:
        record["mode"] = "incremental"
        first = state.last_day + 1
        generator.next(grain)
    elif reached:
        # The workspace was lost. The world is deterministic, so rebuild and carry on.
        record["mode"] = "rebuild"
        generator.full_load(config.day_of(reached))
        first = 0
        generator.next(grain)
    else:
        record["mode"] = "full"
        first = 0
        generator.full_load(config.day_of(full_until))
    last = generator.state().last_day
    record.update(first=str(config.date_of(first)), through=str(config.date_of(last)))

    with Pipeline(workspace) as pipeline, local_api(workspace.api_feed, 0.1) as url:
        results = pipeline.load_files()
        rows = pipeline.load_api(url) + (pipeline.load_postgres(dsn) if dsn else 0)
        rejected = pipeline.unresolved()
        for batch_id, _ in rejected:
            generator.redeliver(batch_id)
        results += pipeline.load_files()
        wrong = mismatches(reconcile(generator, pipeline))
        unresolved = len(pipeline.unresolved())
        checks = run_checks(pipeline.con, record["through"])
    errors = failures(checks, "error")
    record.update(
        rows=rows + sum(r["rows_new"] for r in results),
        rejected=len(rejected),
        duplicates=sum(r["status"] == "duplicate" for r in results),
        wrong=wrong,
        checks=len(checks),
        issues=errors + failures(checks, "warning"),
        status="ok" if wrong == 0 and unresolved == 0 and not errors else "failed",
    )
