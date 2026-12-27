# Architecture

## Generator

`adp.world.World` is the simulated business. Every record is a pure function of the configuration
and the day it originates, using an independent random stream per day. Master data (customers,
products) is the replay of the daily changes up to that day.

Each record carries an **arrival day**, the day its source hands it over. A delivery for a period
is "all records whose arrival day falls in the period". This gives:

- new periods without regenerating or rewriting history;
- the same data whether history is delivered day by day or all at once;
- exact redelivery and backfill of any range;
- a ground truth for reconciliation that does not depend on the pipeline.

`data/state.json` only remembers how far delivery has progressed and which batches were sent. It
holds a fingerprint of the configuration, so data from different configurations cannot be mixed.

## Delivery contract

File sources write `landing/<source>/<sequence>__<batch_id>__a<attempt>/` with the data files and
`manifest.json` (period, load type, schema version, and checksum and row count per file). The
manifest is written last, so a folder without it is ignored.

The REST API serves `GET /v1/loyalty-events?cursor=N&limit=M` and can inject 503 errors; the
client retries with exponential backoff. PostgreSQL captures every insert, update and delete of
`oms.online_orders` in `oms.change_log` through a trigger.

## Warehouse (DuckDB)

| Object | Content |
|---|---|
| `bronze.records` | Every version of every record, unique on entity, key and version |
| `silver.<entity>` | Latest version per key, deleted keys removed |
| `silver.customers_history`, `silver.products_history` | Slowly changing dimension (type 2) views |
| `gold.daily_sales` | Transactions, units and net sales per store and day of sale |
| `gold.sales_by_department` | Net sales and units per product department |
| `gold.sales_by_segment` | Net sales and transactions per segment the customer had when buying |
| `meta.deliveries` | Audit of loaded, duplicate and rejected deliveries |
| `meta.watermarks` | API cursor and PostgreSQL change id |
| `meta.schema_fields` | First delivery and schema version of every field |

## Guarantees

- **Atomicity:** a delivery, or an extracted page with its watermark, is one transaction.
- **Idempotency:** bronze ignores versions it already holds.
- **Order independence:** silver depends on versions, never on arrival order.
- **Incrementality:** only keys touched by new versions are recomputed in silver.

## Scheduled execution

`adp run` is one unattended cycle. On GitHub Actions the workspace and a dump of the order database
are kept in the Actions cache between runs. If they are lost, or the code or configuration changes,
the next run rebuilds the data up to the last date reached (deterministic generation makes this
exact) and continues. The run history is `demo/runs.json` on the published site.

Limits: GitHub can delay scheduled runs, and disables schedules in a public repository after 60
days without repository activity. The history keeps the last 90 runs.

## Load modes

| Mode | Source side | Pipeline side |
|---|---|---|
| Full | `adp full` | `adp load` on an empty warehouse |
| Incremental | `adp next` | `adp load` |
| Backfill | `adp backfill` (file sources) | `adp load`; API and PostgreSQL: `adp load --reset-watermarks` |
| Recovery | `adp redeliver` | `adp load`; an interrupted load is simply run again |
| Reprocess | none | `adp replay` |
