# rodrigo9541 · 2026-08-05
# Diario de bordo: meu "canivete suico" de data engineering. Toda vez que eu
# reescrevia SCD2 ou dedup do zero num projeto novo, perdia tempo e introduzia bug.
# Entao juntei os padroes que mais uso aqui, testados, pra copiar com confianca.
"""Reusable PySpark building blocks: SCD2, dedup, windows and data-quality checks.

Every function is pure (DataFrame in, DataFrame out) so it's trivial to unit-test
and safe to drop into any job. The same patterns in SQL live under sql/.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

HIGH_DATE = "9999-12-31"


def deduplicate_latest(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Keep one row per key: the newest by `order_col`. The bread-and-butter dedup."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def scd2_apply(current: DataFrame, updates: DataFrame, key: str, attrs: list[str]) -> DataFrame:
    """Apply SCD Type 2 changes to a dimension.

    `current` holds existing rows with valid_from / valid_to / is_current.
    `updates` holds the latest snapshot of each key with an `effective_date`.
    Returns the full new dimension: unchanged rows kept, changed rows closed off
    and re-opened, brand-new keys inserted. Only rows whose tracked attributes
    actually changed get a new version - no churn on identical snapshots.
    """
    cur = current.filter(F.col("is_current"))
    join = cur.alias("c").join(updates.alias("u"), on=key, how="outer")

    changed = F.lit(False)
    for a in attrs:
        changed = changed | (~F.col(f"c.{a}").eqNullSafe(F.col(f"u.{a}")))

    has_cur = F.col(f"c.{key}").isNotNull()
    has_upd = F.col(f"u.{key}").isNotNull()

    # Three buckets, rebuilt explicitly so the logic stays readable and testable.
    # 1) unchanged: key still here and no tracked attribute moved -> keep as-is.
    unchanged = join.filter(has_cur & has_upd & ~changed).select("c.*")

    # 2) to_close: changed or disappeared -> stamp valid_to and drop is_current.
    to_close = join.filter(has_cur & (~has_upd | changed)).select(
        *[F.col(f"c.{c}").alias(c) for c in current.columns if c not in ("valid_to", "is_current")],
        F.coalesce(F.col("u.effective_date"), F.current_date()).alias("valid_to"),
        F.lit(False).alias("is_current"),
    )

    # 3) opened: new key, or changed key -> a fresh current version.
    opened = join.filter(has_upd & (~has_cur | changed)).select(
        F.col(f"u.{key}").alias(key),
        *[F.col(f"u.{a}").alias(a) for a in attrs],
        F.col("u.effective_date").alias("valid_from"),
        F.lit(HIGH_DATE).cast("string").alias("valid_to"),
        F.lit(True).alias("is_current"),
    )

    history = current.filter(~F.col("is_current"))
    return history.unionByName(unchanged).unionByName(to_close).unionByName(opened)


def running_total(df: DataFrame, partition: list[str], order_col: str, value_col: str) -> DataFrame:
    """Add a cumulative sum of `value_col` within each partition, ordered by time."""
    w = Window.partitionBy(*partition).orderBy(order_col).rowsBetween(Window.unboundedPreceding, 0)
    return df.withColumn("running_total", F.sum(value_col).over(w))


def rank_within(df: DataFrame, partition: list[str], order_col: str) -> DataFrame:
    """Dense-rank rows within each partition (e.g. top-N per group)."""
    w = Window.partitionBy(*partition).orderBy(F.col(order_col).desc())
    return df.withColumn("rnk", F.dense_rank().over(w))


def quality_report(df: DataFrame, not_null: list[str], ranges: dict[str, tuple]) -> dict[str, int]:
    """Count rule violations without failing. Handy as a pre-load gate.

    Returns {rule_name: violating_row_count}; all zeros means the batch is clean.
    """
    report: dict[str, int] = {}
    for col in not_null:
        report[f"{col}_nulls"] = df.filter(F.col(col).isNull()).count()
    for col, (lo, hi) in ranges.items():
        bad: Column = (F.col(col) < lo) | (F.col(col) > hi)
        report[f"{col}_out_of_range"] = df.filter(bad).count()
    return report
