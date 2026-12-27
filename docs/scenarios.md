# Scenarios

## Forcing faults

Random batch faults come from `[batch_faults]`; `[[inject]]` entries force one on the batch of a
source that covers a date. Both are deterministic for a given configuration. The full load is
never damaged.

```toml
[[inject]]
date = "2025-03-03"
source = "pos"            # erp | pos | crm | csv
fault = "missing_file"    # missing_file | corrupted_file | invalid_values | duplicate
```

## Quality controls

| Layer | Rule | On failure |
|---|---|---|
| Gate, file batches | Positive quantity and price, product present, valid e-mail, customer present | Batch rejected |
| Check, error | Required fields, valid values, amounts, unique keys, known references | Run fails, alert |
| Check, warning | Freshness; newest day between 50% and 150% of the 14-day median of sales lines | Alert |

A run that fails does not save its state, so the next one repeats the same day until the cause is
fixed. To test notifications, run the workflow by hand with `test_alert` enabled.

## Recovery drills

| Drill | Commands |
|---|---|
| Broken batch | `adp load`, `adp status`, `adp redeliver <batch_id>`, `adp load` |
| Crash during load | `adp load --fail-after 2`, then `adp load` |
| Lost warehouse | delete `data/warehouse.duckdb`, then `adp load` |

## Schema evolution

Batches whose period ends on or after `schema_evolution.date` use version 2:

| Entity | Change |
|---|---|
| `sales` | adds `payment_method` |
| `products` | adds `unit_of_measure` |
| `customers` | adds `marketing_opt_in`, renames `zip_code` to `postal_code` |

A version already in bronze keeps the payload it was first delivered with, so backfilling an old
period after the change does not add the new columns to rows that are already loaded.

## Limits

- Batch faults (duplicate, missing, corrupted) apply to the four file sources only.
- Schema evolution applies to the file sources only.
- Backfill by date range applies to the file sources only.
- Late arrival applies to transactional data, not to master data.
- The API feed is append-only: a generator interrupted while publishing can repeat events, which
  bronze discards.
- The generator replays history in memory, so it is meant for months of data at demo volume, not
  for load testing.
