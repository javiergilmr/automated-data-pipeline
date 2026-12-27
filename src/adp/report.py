"""Turn a demo run into a self-contained HTML page a non-developer can read."""

from __future__ import annotations

import json
from pathlib import Path

from .delivery import Generator
from .pipeline import Pipeline
from .quality import run_checks
from .reconcile import reconcile

TEMPLATE = Path(__file__).with_name("report_template.html")


def mismatches(report: list[dict]) -> int:
    """Records that are missing, should not exist, or are out of date."""
    return sum(r["missing"] + r["unexpected"] + r["stale"] for r in report)


def _rows(pipeline: Pipeline, sql: str) -> list[dict]:
    cursor = pipeline.con.execute(sql)
    names = [c[0] for c in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def daily_sales(pipeline: Pipeline) -> list[dict]:
    return _rows(pipeline, "SELECT CAST(sales_date AS VARCHAR) AS date, "
                           "CAST(sum(net_sales) AS DOUBLE) AS value "
                           "FROM gold.daily_sales GROUP BY 1 ORDER BY 1")


def business(pipeline: Pipeline) -> dict:
    """Headline indicators from the gold layer."""
    [totals] = _rows(pipeline, """
        SELECT CAST(sum(net_amount) AS DOUBLE) AS net_sales,
               count(DISTINCT transaction_id) AS transactions,
               CAST(sum(quantity) AS BIGINT) AS units
        FROM silver.sales
    """)
    grouped = {
        name: _rows(pipeline, f"SELECT {column} AS name, CAST(net_sales AS DOUBLE) AS value "
                              f"FROM gold.sales_by_{column} ORDER BY value DESC, name")
        for name, column in (("departments", "department"), ("segments", "segment"))
    }
    return {**totals, **grouped}


def collect(generator: Generator, pipeline: Pipeline, steps: list[dict],
            sales_lost: list[dict]) -> dict:
    deliveries = _rows(pipeline, """
        SELECT source, CAST(period_start AS VARCHAR) AS first,
               CAST(period_end AS VARCHAR) AS last,
               count(*) FILTER (WHERE status = 'duplicate') AS duplicates,
               string_agg(detail, '; ') FILTER (WHERE status = 'rejected') AS problem,
               coalesce(sum(rows_new), 0)::BIGINT AS rows
        FROM meta.deliveries WHERE load_type = 'incremental'
        GROUP BY ALL ORDER BY ALL
    """)
    history = _rows(pipeline, """
        SELECT customer_id, segment, city, CAST(valid_from AS VARCHAR) AS valid_from,
               CAST(valid_to AS VARCHAR) AS valid_to
        FROM silver.customers_history
        WHERE customer_id = (
            SELECT customer_id FROM silver.customers_history
            GROUP BY customer_id ORDER BY count(*) DESC, customer_id LIMIT 1)
        ORDER BY version
    """)
    fields = _rows(pipeline, "SELECT entity, field FROM meta.schema_fields "
                             "WHERE schema_version = 2 ORDER BY ALL")
    return {
        "through": str(generator.cfg.date_of(generator.state().last_day)),
        "postgres": generator.state().postgres,
        "steps": steps,
        "deliveries": deliveries,
        "sales": {"lost": sales_lost, "restored": daily_sales(pipeline)},
        "history": history,
        "business": business(pipeline),
        "fields": fields,
        "reconciliation": reconcile(generator, pipeline),
        "checks": run_checks(pipeline.con,
                             str(generator.cfg.date_of(generator.state().last_day))),
    }



def write_report(target: Path, data: dict) -> None:
    # "<" is escaped so that no value can close the surrounding <script> element.
    payload = json.dumps(data).replace("<", "\\u003c")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(TEMPLATE.read_text(encoding="utf-8").replace("__DATA__", payload),
                      encoding="utf-8", newline="\n")
