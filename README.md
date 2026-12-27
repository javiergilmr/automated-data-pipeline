# Automated Data Pipeline

[![CI](https://github.com/javiergilmr/automated-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/javiergilmr/automated-data-pipeline/actions/workflows/ci.yml)

A reproducible generator of synthetic retail data from six source systems, and an ELT pipeline
that stays correct when those sources misbehave. It demonstrates **full load, incremental load,
backfill, recovery and idempotency**, and proves each one by reconciling the warehouse against
the generator's ground truth. No real data is used.

## Demonstration

**[Open the live demo](https://javiergilmr.github.io/automated-data-pipeline/demo/)**

[![Demonstration report: records out of place after each event, and the delivery board](docs/images/demo.png)](https://javiergilmr.github.io/automated-data-pipeline/demo/)

An interactive report of a real run with all six sources, written for non-developers: what broke,
how many records were wrong at each moment, and how each problem was recovered. Available in
[English](https://javiergilmr.github.io/automated-data-pipeline/demo/?lang=en) and
[Spanish](https://javiergilmr.github.io/automated-data-pipeline/demo/?lang=es). Build your own with
`adp demo --open`.

```mermaid
flowchart LR
    W["Deterministic world<br/>(seed + day)"]
    W --> ERP["ERP<br/>products, stores (CSV)"]
    W --> POS["POS<br/>sales lines (JSONL)"]
    W --> CRM["CRM<br/>customers (CSV)"]
    W --> CSV["CSV files<br/>coupon redemptions"]
    W --> API["REST API<br/>loyalty events"]
    W --> PG["PostgreSQL<br/>online orders"]
    ERP & POS & CRM & CSV -->|batches + manifest| B
    API -->|cursor| B
    PG -->|change log| B
    subgraph DuckDB
      B["bronze<br/>every version"] --> S["silver<br/>current state + history"] --> G["gold<br/>daily sales"]
    end
```

## Automation

The [scheduled pipeline](.github/workflows/pipeline.yml) runs every day on GitHub Actions with all
six sources. Each run delivers the next simulated day, loads it, asks again for rejected batches,
reconciles every record and adds its result to the run history shown in the live demo. A run that
does not reconcile fails the workflow. `adp run` does the same cycle locally.

## Data quality and alerts

Incoming batches must pass row rules before they are loaded. After each run, checks on the whole
warehouse cover required fields, valid values, line amounts, unique keys, references to unknown
products, customers or stores, freshness and daily volume (`adp check`). A failed error check
fails the run. The scheduled workflow then opens a GitHub issue labelled `pipeline-alert`, also
for warnings, and closes it after the next clean run.

## Quick start

Requires Python 3.11+. Docker is only needed for the PostgreSQL source.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
adp demo
```

`adp demo` runs the whole story in `data/demo`: full load, ten daily increments against a flaky
API, redelivery of broken batches, a crash in the middle of a load, a complete replay, and the
loss and backfill of a week of sales.

To include PostgreSQL as the sixth source:

```bash
docker compose up -d --wait
export ADP_PG_DSN=postgresql://adp:adp-local-only@127.0.0.1:55432/adp
# PowerShell: $env:ADP_PG_DSN = "postgresql://adp:adp-local-only@127.0.0.1:55432/adp"
adp demo
```

> `ADP_PG_DSN` must point to a disposable database: a full load (and the demo) drops and
> recreates its `oms` schema.

## Step by step

```bash
adp full --until 2025-02-20      # initial history
adp load                         # load everything new
adp next --grain week            # deliver only the following week (day | week | month)
adp load
adp status                       # loaded, duplicate and rejected deliveries
adp redeliver <batch_id>         # fix a rejected batch, then `adp load`
adp backfill --source pos --from 2025-02-01 --to 2025-02-07
adp replay --from 2025-02-01 --to 2025-02-28
adp reconcile                    # exit code 1 if the warehouse differs from ground truth
adp reset
```

`--config` and `--workspace` go before the command, e.g. `adp --workspace data/other full ...`.

## Controlled scenarios

| Scenario | How it is produced | How the pipeline handles it |
|---|---|---|
| Late-arriving data | Baskets and orders arrive up to 5 days later | Loaded whenever they arrive, dated by event time |
| Out-of-order events | Rows are shuffled; a correction can precede its original | Highest version per key wins |
| Updated records | Sale corrections, order status changes | New version in bronze, silver refreshed |
| Deleted records | Tombstones; hard deletes in PostgreSQL | Removed from silver, kept in bronze |
| Historical changes | Customer segment and city, product price | `silver.customers_history`, `silver.products_history` |
| Schema evolution | New columns and a rename from 2025-03-01 | Aliases and nullable columns; fields are logged |
| Duplicate batches | A batch is delivered twice | Skipped by batch id |
| Missing files | A file listed in the manifest is absent | Whole batch rejected until redelivered |
| Corrupted files | Truncated file, checksum mismatch | Whole batch rejected until redelivered |
| Invalid values | Intact file with impossible values | Quality gate rejects the batch until redelivered |

Rates, seed, volume and forced faults are set in [config/default.toml](config/default.toml).
Details and limits: [docs/scenarios.md](docs/scenarios.md). Design:
[docs/architecture.md](docs/architecture.md).

## Reference data

Volumes are small, but the shape of the data (basket size, quantity, hour and weekday traffic,
department mix, price ranges, discounts) is calibrated from the dunnhumby
*The Complete Journey* dataset. Only the aggregates in
[config/reference_profile.json](config/reference_profile.json) are stored here; the dataset is
not redistributed and no row or identifier is copied. All names, e-mails and keys are invented.

To recalibrate from your own copy: `adp profile --reference <dataset folder>`.

## Development

```bash
ruff check .
pytest
ADP_PG_TEST_DSN=postgresql://adp:adp-local-only@127.0.0.1:55432/adp pytest   # with PostgreSQL
```

## License

[MIT](LICENSE). The dunnhumby dataset used for calibration is not included and keeps its own terms.
