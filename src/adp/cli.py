"""Command line interface: `adp <command>`."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import webbrowser
from pathlib import Path

from .alerts import alert_message
from .api import local_api, make_server
from .automation import read_history, run_cycle
from .config import DEFAULT_CONFIG, DEFAULT_PROFILE, GRAINS, ROOT, load_config
from .delivery import Generator, Workspace
from .demo import DemoFailed, print_report, run_demo
from .pipeline import Pipeline, SimulatedCrash
from .profile import build_profile
from .quality import failures, run_checks
from .reconcile import is_clean, reconcile


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="adp", description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--workspace", type=Path, default=ROOT / "data")
    commands = parser.add_subparsers(dest="command", required=True)

    profile = commands.add_parser("profile", help="recalibrate from the reference dataset")
    profile.add_argument("--reference", type=Path, required=True)
    profile.add_argument("--output", type=Path, default=DEFAULT_PROFILE)

    full = commands.add_parser("full", help="deliver the initial history")
    full.add_argument("--until", required=True, help="last date (YYYY-MM-DD)")

    step = commands.add_parser("next", help="deliver only the following period(s)")
    step.add_argument("--grain", choices=GRAINS)
    step.add_argument("--periods", type=int, default=1)

    backfill = commands.add_parser("backfill", help="re-export a date range of a file source")
    backfill.add_argument("--source", required=True)
    backfill.add_argument("--from", dest="first", required=True)
    backfill.add_argument("--to", dest="last", required=True)

    redeliver = commands.add_parser("redeliver", help="resend a batch cleanly")
    redeliver.add_argument("batch_id")

    load = commands.add_parser("load", help="load everything that is new")
    load.add_argument("--api-url", help="default: start the simulated API for this run")
    load.add_argument("--fail-after", type=int, help="crash after N files (recovery drill)")
    load.add_argument("--reset-watermarks", action="store_true",
                      help="re-extract the API and PostgreSQL from the beginning")

    replay = commands.add_parser("replay", help="re-read loaded deliveries of a period")
    replay.add_argument("--from", dest="first", required=True)
    replay.add_argument("--to", dest="last", required=True)
    replay.add_argument("--source")

    serve = commands.add_parser("serve-api", help="serve the simulated loyalty REST API")
    serve.add_argument("--port", type=int, default=8000)
    serve.add_argument("--failure-rate", type=float, default=0.0)

    commands.add_parser("reconcile", help="compare the warehouse with the ground truth")
    commands.add_parser("status", help="show delivery and load status")
    auto = commands.add_parser("run", help="one unattended cycle: deliver, load, retry, verify")
    auto.add_argument("--history", type=Path, help="run log (default: <workspace>/runs.json)")
    auto.add_argument("--grain", choices=GRAINS)

    alert = commands.add_parser("alert", help="explain what needs attention, if anything")
    alert.add_argument("--history", type=Path, required=True)

    commands.add_parser("check", help="run the data quality checks on the warehouse")
    commands.add_parser("reset", help="delete the workspace")
    demo = commands.add_parser("demo", help="run the end-to-end walkthrough in <workspace>/demo")
    demo.add_argument("--report", type=Path, help="where to write the HTML report")
    demo.add_argument("--open", action="store_true", help="open the report in the browser")
    return parser


def run(args: argparse.Namespace) -> int:
    workspace = Workspace(args.workspace)
    dsn = os.environ.get("ADP_PG_DSN") or None

    if args.command == "profile":
        build_profile(args.reference, args.output)
        print(f"Profile written to {args.output}")
        return 0
    if args.command == "reset":
        # Delete only what adp creates, never the directory the user pointed at.
        for folder in (workspace.landing, workspace.api_feed.parent, workspace.root / "demo"):
            shutil.rmtree(folder, ignore_errors=True)
        for file in (workspace.state_file, workspace.warehouse, workspace.root / "runs.json"):
            file.unlink(missing_ok=True)
        return 0
    if args.command == "alert":
        print(alert_message(read_history(args.history)), end="")
        return 0
    if args.command == "serve-api":
        server = make_server(workspace.api_feed, args.port, args.failure_rate)
        print(f"Serving http://127.0.0.1:{args.port}/v1/loyalty-events (Ctrl+C to stop)")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            server.server_close()
        return 0

    config = load_config(args.config)
    if args.command == "demo":
        report = run_demo(config, Workspace(workspace.root / "demo"), dsn, report=args.report)
        if args.open:
            webbrowser.open(report.resolve().as_uri())
        return 0

    if args.command == "run":
        record = run_cycle(config, workspace, args.history or workspace.root / "runs.json", dsn,
                           os.environ.get("GITHUB_EVENT_NAME", "manual"), grain=args.grain)
        print(json.dumps(record))
        return 0 if record["status"] == "ok" else 1

    generator = Generator(config, workspace, dsn)
    if args.command == "full":
        print("\n".join(generator.full_load(config.day_of(args.until))))
    elif args.command == "next":
        print("\n".join(generator.next(args.grain, args.periods)))
    elif args.command == "backfill":
        print(generator.backfill(args.source, config.day_of(args.first),
                                 config.day_of(args.last)))
    elif args.command == "redeliver":
        print(generator.redeliver(args.batch_id))
    else:
        with Pipeline(workspace) as pipeline:
            return run_pipeline(args, generator, pipeline, dsn)
    return 0


def run_pipeline(args, generator: Generator, pipeline: Pipeline, dsn: str | None) -> int:
    if args.command == "load":
        if args.reset_watermarks:
            pipeline.reset_watermarks()
        print_results(pipeline.load_files(args.fail_after))
        if args.api_url:
            print(f"api: {pipeline.load_api(args.api_url):,} new rows")
        else:
            with local_api(pipeline.ws.api_feed) as url:
                print(f"api: {pipeline.load_api(url):,} new rows")
        if dsn:
            print(f"postgres: {pipeline.load_postgres(dsn):,} new rows")
    elif args.command == "replay":
        print_results(pipeline.replay(args.first, args.last, args.source))
    elif args.command == "reconcile":
        report = reconcile(generator, pipeline)
        print_report(report)
        return 0 if is_clean(report) else 1
    elif args.command == "check":
        through = str(generator.cfg.date_of(generator.state().last_day))
        results = run_checks(pipeline.con, through)
        for r in results:
            print(f"{'FAIL' if r['failed'] else 'ok':<6}{r['severity']:<9}{r['check']:<18}"
                  f"{r['failed']:>7,}")
        return 1 if failures(results, "error") else 0
    elif args.command == "status":
        state = generator.state()
        through = generator.cfg.date_of(state.last_day) if state.last_day >= 0 else "nothing"
        print(f"delivered through: {through}")
        print(f"deliveries pending load: {len(pipeline.pending())}")
        for source, status, count in pipeline.con.execute(
                "SELECT source, status, count(*) FROM meta.deliveries "
                "GROUP BY ALL ORDER BY ALL").fetchall():
            print(f"  {source:<5}{status:<10}{count:>5}")
        for batch_id, detail in pipeline.unresolved():
            print(f"UNRESOLVED {batch_id}: {detail}  ->  adp redeliver {batch_id}")
    return 0


def print_results(results: list[dict]) -> None:
    for r in results:
        print(f"{r['status']:<10}{r['batch_id']:<48}{r['rows_new']:>9,} new  {r['detail']}")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return run(args)
    except (RuntimeError, ValueError, KeyError, DemoFailed, SimulatedCrash) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
