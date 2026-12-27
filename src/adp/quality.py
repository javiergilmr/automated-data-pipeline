"""Data quality: a gate on incoming batches and checks on the loaded warehouse."""

from __future__ import annotations

from collections.abc import Callable


def _positive(field: str) -> Callable[[dict], bool]:
    def rule(row: dict) -> bool:
        try:
            return float(row[field]) > 0
        except (KeyError, TypeError, ValueError):
            return False
    return rule


def _present(field: str) -> Callable[[dict], bool]:
    return lambda row: row.get(field) not in (None, "")


# entity -> (description, rule every incoming row must satisfy). A checksum only proves a file
# arrived as sent; these catch a source that sends wrong values.
ROW_RULES: dict[str, list[tuple[str, Callable[[dict], bool]]]] = {
    "sales": [("quantity must be positive", _positive("quantity")),
              ("unit_price must be positive", _positive("unit_price")),
              ("product_id is required", _present("product_id"))],
    "products": [("unit_price must be positive", _positive("unit_price"))],
    "customers": [("email must be an address", lambda r: "@" in str(r.get("email", "")))],
    "coupon_redemptions": [("customer_id is required", _present("customer_id"))],
}


def violations(entity: str, rows: list[dict]) -> list[str]:
    found = []
    for description, rule in ROW_RULES.get(entity, []):
        failed = sum(1 for row in rows if not rule(row))
        if failed:
            found.append(f"{description}, {failed} rows")
    return found


def _orphans(column: str, entity: str) -> str:
    # Deleted masters may still be referenced by their old sales; ids never seen may not.
    return (f"SELECT count(*) FROM silver.sales s WHERE NOT EXISTS (SELECT 1 FROM bronze.records b "
            f"WHERE b.entity = '{entity}' AND b.business_key = s.{column})")


# (check, severity, query returning the number of failures). An error fails the run.
CHECKS = [
    ("required_fields", "error",
     "SELECT (SELECT count(*) FROM silver.sales WHERE transaction_id IS NULL "
     "OR product_id IS NULL OR net_amount IS NULL OR sold_at IS NULL) "
     "+ (SELECT count(*) FROM silver.online_orders WHERE order_id IS NULL OR status IS NULL)"),
    ("valid_values", "error",
     "SELECT (SELECT count(*) FROM silver.sales WHERE quantity <= 0 OR unit_price <= 0) "
     "+ (SELECT count(*) FROM silver.online_orders WHERE total_amount <= 0 "
     "OR status NOT IN ('created', 'shipped', 'delivered', 'cancelled'))"),
    ("sales_amounts", "error",
     "SELECT count(*) FROM silver.sales "
     "WHERE abs(net_amount - (quantity * unit_price - discount)) > 0.011"),
    ("unique_keys", "error",
     "SELECT count(*) FROM (SELECT _key FROM silver.sales GROUP BY _key HAVING count(*) > 1)"),
    ("known_products", "error", _orphans("product_id", "products")),
    ("known_customers", "error", _orphans("customer_id", "customers")),
    ("known_stores", "error", _orphans("store_id", "stores")),
]

VOLUME_BOUNDS = (0.5, 1.5)  # sales lines of the newest day against the recent median


def run_checks(con, through: str) -> list[dict]:
    """Evaluate every check against the warehouse, loaded up to the date `through`."""
    results = [{"check": name, "severity": severity, "failed": con.execute(sql).fetchone()[0]}
               for name, severity, sql in CHECKS]
    stale = con.execute(
        "SELECT coalesce(max(CAST(sold_at AS DATE)) < CAST(? AS DATE), true) FROM silver.sales",
        [through]).fetchone()[0]
    results.append({"check": "freshness", "severity": "warning", "failed": int(stale)})
    ratio = con.execute("""
        WITH daily AS (SELECT CAST(sold_at AS DATE) AS day, count(*) AS lines
                       FROM silver.sales GROUP BY 1)
        SELECT (SELECT lines FROM daily WHERE day = CAST($day AS DATE)) / median(lines)
        FROM daily WHERE day < CAST($day AS DATE) AND day >= CAST($day AS DATE) - 14
    """, {"day": through}).fetchone()[0]
    low, high = VOLUME_BOUNDS
    results.append({"check": "daily_volume", "severity": "warning",
                    "failed": int(ratio is not None and not low <= ratio <= high)})
    return results


def failures(results: list[dict], severity: str) -> list[dict]:
    return [r for r in results if r["severity"] == severity and r["failed"]]
