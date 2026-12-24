"""Simulated PostgreSQL order-management system with trigger-based change capture."""

from __future__ import annotations

import json

from .world import Record

DDL = """
DROP SCHEMA IF EXISTS oms CASCADE;
CREATE SCHEMA oms;
CREATE TABLE oms.online_orders (
    order_id     text PRIMARY KEY,
    customer_id  text NOT NULL,
    store_id     text NOT NULL,
    status       text NOT NULL,
    total_amount numeric(12,2) NOT NULL,
    version      integer NOT NULL,
    updated_at   timestamp NOT NULL
);
CREATE TABLE oms.change_log (
    change_id bigserial PRIMARY KEY,
    op        char(1) NOT NULL,
    row_data  jsonb NOT NULL
);
CREATE TABLE oms.deleted_orders (order_id text PRIMARY KEY);
CREATE TABLE oms.applied_batches (batch_id text PRIMARY KEY);

CREATE FUNCTION oms.capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO oms.change_log(op, row_data) VALUES ('D', to_jsonb(OLD)
            || jsonb_build_object('version', OLD.version + 1));
        RETURN OLD;
    END IF;
    INSERT INTO oms.change_log(op, row_data) VALUES (left(TG_OP, 1), to_jsonb(NEW));
    RETURN NEW;
END $$;
CREATE TRIGGER capture AFTER INSERT OR UPDATE OR DELETE ON oms.online_orders
    FOR EACH ROW EXECUTE FUNCTION oms.capture();
"""

UPSERT = """
INSERT INTO oms.online_orders
    (order_id, customer_id, store_id, status, total_amount, version, updated_at)
VALUES (%(order_id)s, %(customer_id)s, %(store_id)s, %(status)s, %(total_amount)s,
        %(version)s, %(updated_at)s)
ON CONFLICT (order_id) DO UPDATE SET status = excluded.status,
    total_amount = excluded.total_amount, version = excluded.version,
    updated_at = excluded.updated_at
WHERE excluded.version > oms.online_orders.version
"""


def connect(dsn: str):
    try:
        import psycopg
    except ImportError as error:
        raise RuntimeError('Install PostgreSQL support: pip install -e ".[postgres]"') from error
    return psycopg.connect(dsn)


def reset(dsn: str) -> None:
    with connect(dsn) as con:
        con.execute(DDL)


def apply(dsn: str, batch_id: str, records: list[Record]) -> None:
    """Apply one period of OLTP activity exactly once."""
    with connect(dsn) as con, con.cursor() as cur:
        cur.execute("INSERT INTO oms.applied_batches VALUES (%s) ON CONFLICT DO NOTHING",
                    (batch_id,))
        if cur.rowcount == 0:
            return
        cur.execute("SELECT order_id FROM oms.deleted_orders")
        deleted = {row[0] for row in cur.fetchall()}
        for r in records:
            order_id = r.data["order_id"]
            if order_id in deleted:
                continue
            row = {**r.data, "version": r.version, "updated_at": r.event_time}
            if r.op != "D":
                cur.execute(UPSERT, row)
                continue
            deleted.add(order_id)
            cur.execute("INSERT INTO oms.deleted_orders VALUES (%s)", (order_id,))
            cur.execute("DELETE FROM oms.online_orders WHERE order_id = %s", (order_id,))
            if cur.rowcount == 0:  # deleted before it was ever visible: log the tombstone
                cur.execute("INSERT INTO oms.change_log(op, row_data) VALUES ('D', %s)",
                            (json.dumps(row),))


def changes_since(dsn: str, watermark: int) -> list[tuple[int, str, dict]]:
    with connect(dsn) as con:
        return con.execute(
            "SELECT change_id, op, row_data FROM oms.change_log "
            "WHERE change_id > %s ORDER BY change_id", (watermark,)).fetchall()
