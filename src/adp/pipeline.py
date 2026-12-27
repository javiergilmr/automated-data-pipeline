"""Idempotent ELT into DuckDB: bronze (all versions) -> silver (current state) -> gold.

Guarantees:
* a delivery is loaded in one transaction, or not at all;
* bronze is unique on (entity, business_key, version), so re-loading adds nothing;
* silver keeps the highest version per key, so arrival order does not matter.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
from pathlib import Path

import duckdb
import pyarrow as pa

from . import api, quality
from .contracts import RENAMED_IN_V2, SCHEMAS
from .delivery import META, Workspace
from .world import ENTITIES

DDL = """
CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE TABLE IF NOT EXISTS meta.deliveries (
    delivery VARCHAR PRIMARY KEY, batch_id VARCHAR, source VARCHAR, load_type VARCHAR,
    period_start DATE, period_end DATE, status VARCHAR, detail VARCHAR,
    rows_read BIGINT, rows_new BIGINT, loaded_at TIMESTAMP DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS meta.watermarks (source VARCHAR PRIMARY KEY, value BIGINT);
CREATE TABLE IF NOT EXISTS meta.schema_fields (
    entity VARCHAR, field VARCHAR, schema_version INTEGER, first_delivery VARCHAR,
    PRIMARY KEY (entity, field)
);
CREATE TABLE IF NOT EXISTS bronze.records (
    entity VARCHAR, business_key VARCHAR, version INTEGER, op VARCHAR,
    event_time TIMESTAMP, delivery VARCHAR, payload VARCHAR
);
"""


class SimulatedCrash(RuntimeError):
    """Raised on request to prove that an interrupted load leaves no partial data."""


class InvalidDelivery(ValueError):
    pass


class Pipeline:
    def __init__(self, workspace: Workspace):
        self.ws = workspace
        workspace.root.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(workspace.warehouse))
        self.con.execute(DDL)
        self._create_models()

    def close(self) -> None:
        self.con.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _create_models(self) -> None:
        for entity, columns in SCHEMAS.items():
            typed = ", ".join(f'"{name}" {kind}' for name, kind in columns.items())
            self.con.execute(f"CREATE TABLE IF NOT EXISTS silver.{entity} "
                             f"(_key VARCHAR, _version INTEGER, _event_time TIMESTAMP, {typed})")
        for entity in ("customers", "products"):
            fields = ", ".join(self._extract(n, t) for n, t in SCHEMAS[entity].items())
            self.con.execute(f"""
                CREATE OR REPLACE VIEW silver.{entity}_history AS
                SELECT * EXCLUDE (op), valid_to IS NULL AS is_current FROM (
                    SELECT {fields}, version, op, event_time AS valid_from,
                           lead(event_time) OVER (
                               PARTITION BY business_key ORDER BY version) AS valid_to
                    FROM bronze.records WHERE entity = '{entity}')
                WHERE op <> 'D'
            """)
        self.con.execute("""
            CREATE OR REPLACE VIEW gold.daily_sales AS
            SELECT CAST(sold_at AS DATE) AS sales_date, store_id,
                   count(DISTINCT transaction_id) AS transactions,
                   sum(quantity) AS units, sum(net_amount) AS net_sales
            FROM silver.sales GROUP BY ALL
        """)
        # Dimensions come from bronze: a product or customer deleted later keeps its sales.
        self.con.execute("""
            CREATE OR REPLACE VIEW gold.sales_by_department AS
            WITH products AS (
                SELECT business_key, json_extract_string(payload, '$.department') AS department
                FROM bronze.records WHERE entity = 'products'
                QUALIFY row_number() OVER (PARTITION BY business_key ORDER BY version DESC) = 1)
            SELECT coalesce(p.department, 'UNKNOWN') AS department,
                   sum(s.net_amount) AS net_sales, sum(s.quantity) AS units
            FROM silver.sales s LEFT JOIN products p ON p.business_key = s.product_id
            GROUP BY ALL
        """)
        # The segment the customer had on the day of the sale, not today's.
        self.con.execute("""
            CREATE OR REPLACE VIEW gold.sales_by_segment AS
            WITH versions AS (
                SELECT business_key, version, CAST(event_time AS DATE) AS since,
                       json_extract_string(payload, '$.segment') AS segment
                FROM bronze.records WHERE entity = 'customers' AND op <> 'D'),
            matched AS (
                SELECT s._key, s.net_amount, s.transaction_id, v.segment
                FROM silver.sales s LEFT JOIN versions v
                  ON v.business_key = s.customer_id AND v.since <= CAST(s.sold_at AS DATE)
                QUALIFY row_number() OVER (PARTITION BY s._key ORDER BY v.version DESC) = 1)
            SELECT coalesce(segment, 'unknown') AS segment, sum(net_amount) AS net_sales,
                   count(DISTINCT transaction_id) AS transactions
            FROM matched GROUP BY ALL
        """)

    @staticmethod
    def _extract(name: str, kind: str) -> str:
        return f"TRY_CAST(json_extract_string(payload, '$.{name}') AS {kind}) AS \"{name}\""

    # -- file deliveries ---------------------------------------------------

    def pending(self) -> list[Path]:
        done = {r[0] for r in self.con.execute("SELECT delivery FROM meta.deliveries").fetchall()}
        folders = [p.parent for p in self.ws.landing.glob("*/*/manifest.json")]
        return sorted((f for f in folders if f.name not in done), key=lambda f: f.name)

    def load_files(self, fail_after: int | None = None) -> list[dict]:
        """Load every new delivery. `fail_after` crashes after that many data files."""
        counter = [0]
        return [self._load_delivery(folder, fail_after, counter) for folder in self.pending()]

    def _load_delivery(self, folder: Path, fail_after: int | None, counter: list[int],
                       replay: bool = False) -> dict:
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        result = {"delivery": folder.name, "batch_id": manifest["batch_id"],
                  "status": "loaded", "detail": "", "rows_read": 0, "rows_new": 0}
        already = self.con.execute(
            "SELECT count(*) FROM meta.deliveries WHERE batch_id = ? AND status = 'loaded'",
            [manifest["batch_id"]]).fetchone()[0]
        # A backfill is an explicit re-export: it may reuse a batch id and must be read.
        if already and not replay and manifest["load_type"] != "backfill":
            result["status"] = "duplicate"
            self._register(manifest, result)
            return result
        # A replay never rewrites the audit record of the original load.
        register = (lambda *_: None) if replay else self._register
        try:
            tables = [self._read(folder, spec) for spec in manifest["files"]]
        except InvalidDelivery as error:
            result.update(status="rejected", detail=str(error))
            register(manifest, result)
            return result
        self.con.begin()
        try:
            for spec, rows in zip(manifest["files"], tables, strict=True):
                result["rows_read"] += len(rows)
                result["rows_new"] += self._ingest(spec["entity"], rows, folder.name,
                                                   manifest["schema_version"])
                counter[0] += 1
                if fail_after is not None and counter[0] >= fail_after:
                    raise SimulatedCrash(f"Simulated crash while loading {folder.name}")
            register(manifest, result)
            self.con.commit()
        except BaseException:
            self.con.rollback()
            raise
        return result

    def _read(self, folder: Path, spec: dict) -> list[dict]:
        path = folder / spec["name"]
        if not path.is_file():
            raise InvalidDelivery(f"missing file: {spec['name']}")
        content = path.read_bytes()
        if hashlib.sha256(content).hexdigest() != spec["sha256"]:
            raise InvalidDelivery(f"corrupted file (checksum mismatch): {spec['name']}")
        text = content.decode("utf-8")
        if spec["format"] == "jsonl":
            rows = [json.loads(line) for line in text.splitlines()]
        else:
            rows = [{k: (v if v != "" else None) for k, v in row.items()}
                    for row in csv.DictReader(io.StringIO(text))]
        if len(rows) != spec["rows"]:
            raise InvalidDelivery(f"row count mismatch: {spec['name']}")
        if broken := quality.violations(spec["entity"], rows):
            raise InvalidDelivery(f"invalid values: {spec['name']} ({'; '.join(broken)})")
        return rows

    def _register(self, manifest: dict, result: dict) -> None:
        self.con.execute(
            "INSERT OR REPLACE INTO meta.deliveries (delivery, batch_id, source, load_type, "
            "period_start, period_end, status, detail, rows_read, rows_new) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [result["delivery"], manifest["batch_id"], manifest["source"], manifest["load_type"],
             manifest["period_start"], manifest["period_end"], result["status"],
             result["detail"], result["rows_read"], result["rows_new"]])

    # -- shared ingestion --------------------------------------------------

    def _ingest(self, entity: str, rows: list[dict], delivery: str,
                schema_version: int) -> int:
        """Append unseen versions to bronze and refresh the touched silver keys."""
        if not rows:
            return 0
        key_fields = ENTITIES[entity][1]
        renamed = RENAMED_IN_V2.get(entity, {})
        for field in sorted({f for row in rows for f in row} - set(META)):
            self.con.execute("INSERT OR IGNORE INTO meta.schema_fields VALUES (?, ?, ?, ?)",
                             [entity, field, schema_version, delivery])
        staged = []
        for row in rows:
            data = {k: v for k, v in row.items() if k not in META}
            for canonical, old in renamed.items():
                if old in data:
                    data[canonical] = data.pop(old)
            staged.append({
                "business_key": "|".join(str(data[f]) for f in key_fields),
                "version": int(row["version"]), "op": row["op"],
                "event_time": row["event_time"], "payload": json.dumps(data),
            })
        self.con.register("incoming", pa.Table.from_pylist(staged))
        self.con.execute(f"""
            CREATE OR REPLACE TEMP TABLE fresh AS
            SELECT DISTINCT ON (business_key, version) * FROM incoming i
            WHERE NOT EXISTS (
                SELECT 1 FROM bronze.records b WHERE b.entity = '{entity}'
                  AND b.business_key = i.business_key AND b.version = i.version)
        """)
        self.con.unregister("incoming")
        new = self.con.execute("SELECT count(*) FROM fresh").fetchone()[0]
        if new:
            self.con.execute(f"""
                INSERT INTO bronze.records
                SELECT '{entity}', business_key, version, op, CAST(event_time AS TIMESTAMP),
                       ?, payload FROM fresh
            """, [delivery])
            self._refresh_silver(entity, "SELECT business_key FROM fresh")
        return new

    def _refresh_silver(self, entity: str, keys_sql: str) -> None:
        fields = ", ".join(self._extract(n, t) for n, t in SCHEMAS[entity].items())
        self.con.execute(f"DELETE FROM silver.{entity} WHERE _key IN ({keys_sql})")
        self.con.execute(f"""
            INSERT INTO silver.{entity}
            SELECT business_key, version, event_time, {fields} FROM (
                SELECT * FROM bronze.records
                WHERE entity = '{entity}' AND business_key IN ({keys_sql})
                QUALIFY row_number() OVER (PARTITION BY business_key ORDER BY version DESC) = 1)
            WHERE op <> 'D'
        """)

    # -- cursor / watermark sources ----------------------------------------

    def watermark(self, source: str) -> int:
        row = self.con.execute("SELECT value FROM meta.watermarks WHERE source = ?",
                               [source]).fetchone()
        return row[0] if row else 0

    def reset_watermarks(self) -> None:
        self.con.execute("DELETE FROM meta.watermarks")

    def _commit_extract(self, source: str, entity: str, rows: list[dict], mark: int) -> int:
        """Rows and watermark move together, so a crash never skips or half-loads data."""
        self.con.begin()
        try:
            new = self._ingest(entity, rows, f"{source}@{mark}", 1)
            self.con.execute("INSERT OR REPLACE INTO meta.watermarks VALUES (?, ?)",
                             [source, mark])
            self.con.commit()
        except BaseException:
            self.con.rollback()
            raise
        return new

    def load_api(self, base_url: str) -> int:
        new, more = 0, True
        while more:
            cursor = self.watermark("api")
            page = api.fetch_page(base_url, cursor)
            more = page["has_more"]
            if page["data"]:
                new += self._commit_extract("api", "loyalty_events", page["data"],
                                            page["next_cursor"])
        return new

    def load_postgres(self, dsn: str) -> int:
        from . import pg
        changes = pg.changes_since(dsn, self.watermark("postgres"))
        if not changes:
            return 0
        rows = [{**{c: data[c] for c in SCHEMAS["online_orders"]}, "op": op,
                 "version": data["version"], "event_time": data["updated_at"]}
                for _, op, data in changes]
        return self._commit_extract("postgres", "online_orders", rows, changes[-1][0])

    # -- operations --------------------------------------------------------

    def replay(self, first: str, last: str, source: str | None = None) -> list[dict]:
        """Re-read loaded deliveries overlapping a period. Safe to run any number of times."""
        deliveries = self.con.execute(
            "SELECT delivery, source FROM meta.deliveries WHERE status = 'loaded' "
            "AND period_end >= ? AND period_start <= ? AND (? IS NULL OR source = ?) "
            "ORDER BY delivery", [first, last, source, source]).fetchall()
        return [self._load_delivery(self.ws.landing / src / name, None, [0], replay=True)
                for name, src in deliveries]

    def purge(self, entity: str, first: str, last: str) -> int:
        """Delete a business-date range, simulating data loss that a backfill must repair."""
        where = ("entity = ? AND business_key IN (SELECT business_key FROM bronze.records "
                 "WHERE entity = ? AND version = 1 AND CAST(event_time AS DATE) BETWEEN ? AND ?)")
        params = [entity, entity, first, last]
        self.con.begin()
        try:
            self.con.execute(f"CREATE OR REPLACE TEMP TABLE purged AS "
                             f"SELECT DISTINCT business_key FROM bronze.records WHERE {where}",
                             params)
            count = self.con.execute("SELECT count(*) FROM purged").fetchone()[0]
            self.con.execute("DELETE FROM bronze.records WHERE entity = ? AND business_key IN "
                             "(SELECT business_key FROM purged)", [entity])
            self._refresh_silver(entity, "SELECT business_key FROM purged")
            self.con.commit()
        except BaseException:
            self.con.rollback()
            raise
        return count

    def unresolved(self) -> list[tuple[str, str]]:
        """Rejected batches that no later delivery has repaired."""
        return self.con.execute("""
            SELECT batch_id, any_value(detail) FROM meta.deliveries d
            WHERE status = 'rejected' AND NOT EXISTS (
                SELECT 1 FROM meta.deliveries ok
                WHERE ok.batch_id = d.batch_id AND ok.status = 'loaded')
            GROUP BY batch_id ORDER BY batch_id
        """).fetchall()

    def current_state(self) -> dict[str, dict[str, int]]:
        return {entity: dict(self.con.execute(
            f"SELECT _key, _version FROM silver.{entity}").fetchall()) for entity in SCHEMAS}
