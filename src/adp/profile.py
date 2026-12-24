"""Derive aggregate calibration statistics from the Dunnhumby reference data.

Only aggregates leave this module: no row, identifier or household attribute of the
reference dataset is copied into the synthetic world.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

DEPARTMENTS = (
    "GROCERY", "DRUG GM", "PRODUCE", "MEAT", "MEAT-PCKGD", "DELI", "PASTRY",
    "NUTRITION", "COSMETICS", "SEAFOOD-PCKGD", "FLORAL",
)


def build_profile(reference_dir: Path | str, output: Path | str) -> dict:
    reference = Path(reference_dir)
    con = duckdb.connect()
    for name, file in (("tx", "transaction_data.csv"), ("product", "product.csv")):
        source = (reference / file).as_posix().replace("'", "''")
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_csv_auto('{source}')")
    departments = ", ".join(f"'{d}'" for d in DEPARTMENTS)
    con.execute(f"""
        CREATE TABLE lines AS
        SELECT t.BASKET_ID, t.DAY, CAST(t.TRANS_TIME AS INTEGER) // 100 AS hour, t.QUANTITY AS qty,
               t.SALES_VALUE / t.QUANTITY AS price, t.RETAIL_DISC < 0 AS discounted,
               -t.RETAIL_DISC / nullif(t.SALES_VALUE - t.RETAIL_DISC, 0) AS discount_share,
               p.DEPARTMENT AS department, p.BRAND AS brand
        FROM tx t JOIN product p USING (PRODUCT_ID)
        WHERE t.QUANTITY BETWEEN 1 AND 20 AND t.SALES_VALUE > 0
          AND p.DEPARTMENT IN ({departments})
    """)

    def weights(sql: str) -> list[list]:
        rows = con.execute(sql).fetchall()
        total = sum(r[1] for r in rows)
        return [[r[0], round(r[1] / total, 6)] for r in rows]

    profile = {
        "basket_size": weights(
            "SELECT least(n, 40) k, count(*) FROM "
            "(SELECT count(*) n FROM lines GROUP BY BASKET_ID) GROUP BY k ORDER BY k"),
        "quantity": weights(
            "SELECT least(qty, 6) k, count(*) FROM lines GROUP BY k ORDER BY k"),
        "hour": weights(
            "SELECT hour, count(DISTINCT BASKET_ID) FROM lines GROUP BY hour ORDER BY hour"),
        "weekday": weights(
            "SELECT DAY % 7 k, count(DISTINCT BASKET_ID) FROM lines GROUP BY k ORDER BY k"),
        "department": weights(
            "SELECT department, count(*) FROM lines GROUP BY department ORDER BY department"),
        "price_quantiles": {
            dept: [round(v, 2) for v in quantiles]
            for dept, quantiles in con.execute(
                "SELECT department, quantile_cont(price, [0.05, 0.25, 0.5, 0.75, 0.95]) "
                "FROM lines GROUP BY department ORDER BY department").fetchall()
        },
        "private_label_share": round(con.execute(
            "SELECT avg((brand = 'Private')::INT) FROM lines").fetchone()[0], 4),
        "discount_rate": round(con.execute(
            "SELECT avg(discounted::INT) FROM lines").fetchone()[0], 4),
        "discount_share": round(con.execute(
            "SELECT median(discount_share) FROM lines WHERE discounted").fetchone()[0], 4),
    }
    Path(output).write_text(json.dumps(profile, indent=1) + "\n", encoding="utf-8", newline="\n")
    return profile
