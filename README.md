# telecom-lakehouse-pipeline

A medallion pipeline in PySpark that takes raw subscriber, usage and billing files to a star schema, and refuses to finish a batch unless every row and every cent is accounted for.

The data is synthetic, generated for a fictional carrier. Nothing here comes from a real company's systems.

## What it does

```mermaid
flowchart LR
    R[Raw files<br/>CSV and JSON lines] --> B[Bronze<br/>as landed, all strings]
    B --> S[Silver<br/>typed, de-duplicated]
    B --> Q[Quarantine<br/>rejects with a reason]
    S --> G[Gold<br/>star schema]
    G --> C{Quality checks<br/>and reconciliation}
    C -->|pass| OK[Batch succeeds]
    C -->|fail| X[Batch fails<br/>run report kept]
```

| Layer | Tables | Rule |
| --- | --- | --- |
| Bronze | `subscribers`, `usage`, `invoices` | Stored exactly as received, plus source file, load time and batch date |
| Silver | the same three, `plans`, `quarantine` | Cast, de-duplicated, validated. A bad row is quarantined with its reason, never dropped |
| Gold | `dim_subscriber` (SCD type 2), `dim_plan`, `dim_date`, `fact_usage_daily`, `fact_invoice` | Facts point at the subscriber version that was true on the day |

## Quick start

Requires Python 3.10+ and Java 17 or 21.

```bash
pip install -e ".[dev]"
lakehouse generate --dates 2026-11-01 2026-11-02
lakehouse run --batch-date 2026-11-01
lakehouse run --batch-date 2026-11-02
pytest -q
```

Output of the second batch:

```text
"usage":    { "bronze": 624, "silver": 615, "quarantined": 6, "duplicates": 3 }
"invoices": { "bronze": 208, "silver": 205, "quarantined": 2, "duplicates": 1 }
11 quality checks and 5 reconciliations passed
```

Tables are written under `data/lake/`, and each run leaves a JSON report in `data/lake/ops/`.

### Delta Lake

The storage format is a setting. Parquet is the default because it needs nothing beyond PySpark.

```bash
pip install -e ".[dev,delta]"
LAKEHOUSE_FORMAT=delta lakehouse run --batch-date 2026-11-01
```

CI runs the whole test suite and both batches on Parquet and on Delta.

## The parts worth reading

### Slowly changing subscriber dimension (`gold.py`)

A subscriber who changes plan gets their current row closed and a new one opened, with validity as a half-open range `[valid_from, valid_to)`. Usage and invoices join on the range, so an invoice from before a plan change still reports under the old plan.

- Surrogate keys are a hash of the subscriber id and `valid_from`, so a re-run produces the same keys.
- A batch older than the newest version is refused before anything is written. Applying it would rewrite history.

### Quarantine instead of filtering (`silver.py`)

Each cleaner returns three things: valid rows, rejected rows with a reason, and a count of duplicates removed. Every bronze row lands in exactly one of them. Rejects are stored whole as JSON, so they can be inspected and replayed.

### Reconciliation (`reconcile.py`)

After each batch:

| Check | Meaning |
| --- | --- |
| `*_rows_accounted_for` | bronze rows = silver rows + quarantined + duplicates |
| `usage_quantity_silver_to_gold` | total usage is the same before and after aggregation |
| `invoice_amount_silver_to_gold` | total billed amount is the same in silver and in the fact table |

Amounts are decimals end to end, so the comparison is exact.

### Quality checks (`quality.py`)

Eleven checks on the gold layer, each written as a query that returns the offending rows: unique keys, exactly one current version per subscriber, versions that chain without gaps or overlaps, and no fact row pointing at a missing dimension row.

### Tests that know the answer

The generator injects a fixed set of defects per batch (duplicates, missing ids, bad amounts, unknown subscribers) and writes a manifest of what it injected. The tests compare the pipeline's counts and totals with that manifest, so they check real numbers and not just that the job ran.

## Design decisions

- **Bronze is all strings.** Casting at ingestion loses the bad value. Keeping it lets a silver rule be fixed and the batch replayed without going back to the source.
- **Batches are idempotent.** Bronze and silver overwrite only the partition for the batch date. Re-running a batch gives identical tables, and a test asserts it.
- **The dimension is recomputed and overwritten, not merged.** That keeps one code path for Parquet and Delta. For a large dimension on Delta, a `MERGE` that touches only changed keys is the better choice.
- **The run report is written before the batch fails.** A failed batch still leaves its counts and check results to debug with.

## Limitations

- Facts are rebuilt from all of silver on every batch. At real volume they should be rebuilt per partition.
- Duplicates are removed within a batch. A duplicate that arrives in a later batch is not detected.
- A subscriber who disappears from the snapshot is left open; there is no deletion handling.
- It runs on local Spark. Scheduling, retries and alerting belong to an orchestrator such as Airflow, which is out of scope here.

## Layout

```text
src/lakehouse/generate.py   synthetic raw files and the defect manifest
src/lakehouse/bronze.py     raw readers
src/lakehouse/silver.py     cleaning and quarantine
src/lakehouse/gold.py       SCD2 dimension, facts, date dimension
src/lakehouse/quality.py    gold-layer checks
src/lakehouse/reconcile.py  row and amount reconciliation
src/lakehouse/pipeline.py   batch runner and CLI
src/lakehouse/lake.py       Spark session and table I/O
tests/                      SCD2 unit tests and end-to-end tests
```
