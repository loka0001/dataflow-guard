# DataFlow-Guard

[![ci](https://github.com/loka0001/dataflow-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/loka0001/dataflow-guard/actions/workflows/ci.yml)

Load CSV or JSON batches into SQLite behind a data contract. Good rows are upserted, bad rows go to a quarantine table with the reason, and running the same batch again changes nothing.

![Three CLI runs: a clean batch, a messy batch, and the messy batch again with unchanged totals](docs/screenshot.png)

## Why

A pipeline that crashes on one bad row stops the business. A pipeline that loads bad rows corrupts it quietly. This one does neither: it separates the two, records why, and tells the scheduler when too much of a batch is bad.

## How to run

Python 3.10 or later.

```bash
git clone https://github.com/loka0001/dataflow-guard.git
cd dataflow-guard
pip install -e .

dataflow-guard --contract fixtures/orders_contract.json \
  --data fixtures/orders_batch_1.csv \
  --db output/orders.db --report output/quality.md --json-report output/metrics.json
```

`python demo/demo_pipeline.py` runs a clean batch, then a messy one, and prints each quarantined row.

| Exit code | Meaning |
|---|---|
| 0 | Quarantine rate is within `max_quarantine_rate` |
| 2 | The rate was exceeded. Valid rows were still loaded; check the report |
| other | The run failed |

## The contract

```json
{
  "name": "ecommerce_orders",
  "primary_key": ["order_id"],
  "max_quarantine_rate": 0.20,
  "columns": [
    {"name": "order_id", "data_type": "str", "regex_pattern": "^ORD-\\d{5}$"},
    {"name": "order_amount", "data_type": "float", "min_value": 0.01, "max_value": 50000},
    {"name": "status", "data_type": "str", "allowed_values": ["PENDING", "SHIPPED", "REFUNDED"]}
  ]
}
```

Types are `str`, `int`, `float`, `bool` (`true/false`, `yes/no`, `1/0`) and `datetime` (ISO 8601). Columns are required unless `nullable` is true. Table and column names must be plain identifiers.

## How it works

```mermaid
flowchart LR
  A[CSV or JSON batch] --> B[Validator]
  C[Contract] --> B
  B -->|valid| D[(Target table<br/>upsert on primary key)]
  B -->|invalid| E[(Quarantine table<br/>row + reason)]
  B --> F[Markdown and JSON reports]
```

Rules that protect the data:

- CSV values are read as text, so an ID like `007` stays `007`.
- A primary key that appears twice in one batch is ambiguous: all of those rows are quarantined.
- A missing column fails the whole batch.
- Quarantine rows are stored once per unique row and reason.

```
dataflow_guard/contracts.py      contract models
dataflow_guard/validator.py      row checks
dataflow_guard/pipeline.py       SQLite upsert, quarantine, audit log
dataflow_guard/observability.py  reports
dataflow_guard/cli.py            command line
```

Scope: a single-process library for batches that fit in memory.

## Test

```bash
pip install -e .[dev]
pytest
```

CI runs lint, tests and the demo on Python 3.10, 3.11 and 3.12.

## License

[MIT](LICENSE). Third-party libraries are listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
