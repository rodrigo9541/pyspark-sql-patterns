# PySpark + SQL Patterns

![CI](https://github.com/rodrigo9541/pyspark-sql-patterns/actions/workflows/ci.yml/badge.svg)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-DuckDB%20tested-FFF000)
![pytest](https://img.shields.io/badge/pytest-11%20tests-0A9EDC?logo=pytest&logoColor=white)

A small, **tested** library of the data-engineering patterns I reach for on every project - each one implemented **both in PySpark and in plain SQL**, so I can drop whichever fits the stack. No framework, no magic: pure functions and standard SQL, with tests that assert the actual behaviour.

## The patterns

| Pattern | PySpark | SQL | What it solves |
|---|---|---|---|
| **SCD Type 2** | `scd2_apply()` | `sql/scd2_from_events.sql` | Track dimension history: close changed rows, open new versions, no churn on identical snapshots |
| **Dedup latest** | `deduplicate_latest()` | `sql/dedup_latest.sql` | One row per key, newest wins (CDC feeds resend) |
| **Running total** | `running_total()` | `sql/running_total.sql` | Cumulative sum over an ordered window |
| **Top-N / ranking** | `rank_within()` | (window in SQL) | Dense-rank rows within a group |
| **Data-quality report** | `quality_report()` | - | Count null/range violations as a pre-load gate, without failing the job |

## Two takes on SCD2

- **PySpark** (`scd2_apply`): join the current dimension to the latest snapshot, then rebuild it in three explicit buckets - *unchanged* kept as-is, *changed/removed* closed with a `valid_to`, *new/changed* opened as the current version. A key whose tracked attributes didn't move produces **no new version**.
- **SQL** (`scd2_from_events.sql`): the neat `LEAD()` trick - the start of a key's *next* change event is the `valid_to` of the current one, and the last event per key (no next) is `is_current`. No `MERGE`, no procedural loop.

## Tested for real

`tests/` runs the PySpark functions on a local Spark and the **actual `.sql` files** on DuckDB - the SCD2 test covers a customer who moved cities (new version), one who didn't change (no churn), and a brand-new customer.

```bash
pip install -e ".[dev]"
pytest -q        # 11 tests: PySpark (needs Java 17) + DuckDB SQL
```

## Use it

```python
from patterns.pyspark_patterns import scd2_apply, deduplicate_latest, quality_report

clean = deduplicate_latest(cdc_df, keys=["order_id"], order_col="updated_at")
report = quality_report(clean, not_null=["order_id"], ranges={"amount": (0, 1_000_000)})
new_dim = scd2_apply(current_dim, latest_snapshot, key="cust_id", attrs=["city", "tier"])
```
