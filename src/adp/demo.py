"""End-to-end walkthrough: full, incremental, recovery, backfill and idempotency."""

from __future__ import annotations

import shutil
from pathlib import Path

from .api import local_api
from .config import Config
from .delivery import Generator, Workspace
from .pipeline import Pipeline, SimulatedCrash
from .reconcile import is_clean, reconcile
from .report import collect, daily_sales, mismatches, write_report


class DemoFailed(AssertionError):
    pass


def check(condition: bool, message: str) -> None:
    if not condition:
        raise DemoFailed(message)
    print(f"   OK  {message}")


def run_demo(config: Config, workspace: Workspace, dsn: str | None = None,
             full_until: str = "2025-02-25", days: int = 10,
             report: Path | None = None) -> Path:
    shutil.rmtree(workspace.root, ignore_errors=True)
    generator = Generator(config, workspace, dsn)
    with Pipeline(workspace) as pipeline, local_api(workspace.api_feed, 0.15) as url:

        def load():
            results = pipeline.load_files()
            new = pipeline.load_api(url) + (pipeline.load_postgres(dsn) if dsn else 0)
            return results, new + sum(r["rows_new"] for r in results)

        steps, snapshots = [], {}

        def record(title: str, event: str) -> None:
            """Measure how far the warehouse is from the truth at this moment."""
            steps.append({"title": title, "event": event,
                          "wrong": mismatches(reconcile(generator, pipeline))})

        print(f"1. Full load: history up to {full_until}")
        generator.full_load(config.day_of(full_until))
        _, new = load()
        check(is_clean(reconcile(generator, pipeline)), f"{new:,} rows loaded and reconciled")
        record("Full load", f"{new:,} rows of history loaded")

        print(f"2. Incremental load: {days} daily deliveries (API fails 15% of calls)")
        for _ in range(days):
            generator.next("day")
            load()
        duplicates = pipeline.con.execute(
            "SELECT count(*) FROM meta.deliveries WHERE status = 'duplicate'").fetchone()[0]
        check(duplicates > 0, f"{duplicates} duplicate batch(es) detected and skipped")
        broken = pipeline.unresolved()
        check(bool(broken), f"{len(broken)} batch(es) rejected:")
        for batch_id, detail in broken:
            print(f"         {batch_id}: {detail}")
        record("Broken deliveries", f"{len(broken)} batches rejected, "
                                    f"{duplicates} duplicates skipped")

        print("3. Recovery: redeliver rejected batches")
        for batch_id, _ in broken:
            generator.redeliver(batch_id)
        load()
        check(not pipeline.unresolved(), "no unresolved batches")
        check(is_clean(reconcile(generator, pipeline)), "warehouse matches ground truth")
        record("Redelivery", "Rejected batches sent again and loaded")

        print("4. Recovery: crash in the middle of a weekly load")
        before = pipeline.current_state()
        generator.next("week")
        try:
            pipeline.load_files(fail_after=2)
        except SimulatedCrash as crash:
            print(f"   ..  {crash}")
        record("Crash mid-load", "Process stopped; the open transaction rolled back")
        load()
        for batch_id, _ in pipeline.unresolved():
            generator.redeliver(batch_id)
        load()
        check(pipeline.current_state() != before, "rerun completed the interrupted load")
        check(is_clean(reconcile(generator, pipeline)), "warehouse matches ground truth")
        record("Rerun", "Same command run again")

        print("5. Idempotency: run everything again")
        snapshot = pipeline.current_state()
        first, last = str(config.date_of(0)), str(config.date_of(generator.state().last_day))
        pipeline.reset_watermarks()
        replayed = pipeline.replay(first, last)
        _, new = load()
        check(new == 0 and sum(r["rows_new"] for r in replayed) == 0,
              f"{len(replayed)} deliveries replayed, 0 new rows")
        check(pipeline.current_state() == snapshot, "silver is unchanged")
        record("Full replay", f"{len(replayed)} deliveries reprocessed, 0 new rows")

        print("6. Backfill: lose a week of sales, then re-export it from the POS")
        lost = pipeline.purge("sales", "2025-02-01", "2025-02-07")
        check(not is_clean(reconcile(generator, pipeline)), f"{lost:,} sales lines purged")
        record("Data loss", f"{lost:,} sales lines deleted on purpose")
        snapshots["lost"] = daily_sales(pipeline)
        generator.backfill("pos", config.day_of("2025-02-01"), config.day_of("2025-02-07"))
        load()
        check(is_clean(reconcile(generator, pipeline)), "warehouse matches ground truth")
        record("Backfill", "Source re-exported the lost week")

        print("\nSchema evolution (fields first seen in schema v2 deliveries):")
        for entity, field in pipeline.con.execute(
                "SELECT entity, field FROM meta.schema_fields WHERE schema_version = 2 "
                "ORDER BY ALL").fetchall():
            print(f"   {entity}.{field}")
        print("\nReconciliation")
        print_report(reconcile(generator, pipeline))

        target = report or workspace.root / "report.html"
        write_report(target, collect(generator, pipeline, steps, snapshots["lost"]))
        print(f"\nVisual report: {target.resolve()}")
        return target


def print_report(report: list[dict]) -> None:
    columns = ("entity", "expected", "actual", "missing", "unexpected", "stale")
    print("   " + "".join(f"{c:<20}" if c == "entity" else f"{c:>11}" for c in columns))
    for row in report:
        print("   " + "".join(f"{row[c]:<20}" if c == "entity" else f"{row[c]:>11,}"
                              for c in columns))
