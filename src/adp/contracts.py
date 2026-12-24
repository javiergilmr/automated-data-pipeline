"""Data contracts shared by producers and the loader."""

from __future__ import annotations

# entity -> {column: DuckDB type}. Columns introduced by schema v2 are nullable.
SCHEMAS: dict[str, dict[str, str]] = {
    "products": {
        "product_id": "VARCHAR", "description": "VARCHAR", "department": "VARCHAR",
        "brand": "VARCHAR", "unit_price": "DECIMAL(10,2)", "unit_of_measure": "VARCHAR",
    },
    "stores": {
        "store_id": "VARCHAR", "name": "VARCHAR", "region": "VARCHAR", "format": "VARCHAR",
    },
    "sales": {
        "transaction_id": "VARCHAR", "line_no": "INTEGER", "store_id": "VARCHAR",
        "customer_id": "VARCHAR", "product_id": "VARCHAR", "quantity": "INTEGER",
        "unit_price": "DECIMAL(10,2)", "discount": "DECIMAL(10,2)",
        "net_amount": "DECIMAL(12,2)", "payment_method": "VARCHAR", "sold_at": "TIMESTAMP",
    },
    "customers": {
        "customer_id": "VARCHAR", "full_name": "VARCHAR", "email": "VARCHAR",
        "city": "VARCHAR", "postal_code": "VARCHAR", "segment": "VARCHAR",
        "marketing_opt_in": "BOOLEAN",
    },
    "coupon_redemptions": {
        "redemption_id": "VARCHAR", "customer_id": "VARCHAR", "coupon_code": "VARCHAR",
        "campaign": "VARCHAR", "transaction_id": "VARCHAR",
    },
    "loyalty_events": {
        "event_id": "VARCHAR", "customer_id": "VARCHAR", "event_type": "VARCHAR",
        "points": "INTEGER", "transaction_id": "VARCHAR",
    },
    "online_orders": {
        "order_id": "VARCHAR", "customer_id": "VARCHAR", "store_id": "VARCHAR",
        "status": "VARCHAR", "total_amount": "DECIMAL(12,2)",
    },
}

# Fields that only exist from schema v2 on.
ADDED_IN_V2 = {
    "sales": ("payment_method",),
    "products": ("unit_of_measure",),
    "customers": ("marketing_opt_in",),
}
# Fields renamed in schema v2: {entity: {canonical name: v1 name}}.
RENAMED_IN_V2 = {"customers": {"postal_code": "zip_code"}}


def to_source_schema(entity: str, data: dict, version: int) -> dict:
    """Shape a canonical record the way the source system exports it in schema `version`."""
    if version >= 2:
        return dict(data)
    renamed = RENAMED_IN_V2.get(entity, {})
    added = ADDED_IN_V2.get(entity, ())
    return {renamed.get(k, k): v for k, v in data.items() if k not in added}
