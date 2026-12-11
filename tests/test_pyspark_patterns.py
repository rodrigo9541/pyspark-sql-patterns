# rodrigo9541 · 2026-08-08
# Diario de bordo: testando o canivete suico. SCD2 e traicoeiro, entao caprichei:
# um cliente que mudou de cidade (nova versao), um que nao mudou nada (sem churn)
# e um cliente novo. Se isso passa, eu confio de olhos fechados em producao.
import pytest
from pyspark.sql import SparkSession

from patterns.pyspark_patterns import (
    deduplicate_latest,
    quality_report,
    rank_within,
    running_total,
    scd2_apply,
)


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("patterns-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


def test_deduplicate_latest(spark):
    df = spark.createDataFrame(
        [("a", 1, "2024-01-01"), ("a", 2, "2024-02-01"), ("b", 9, "2024-01-01")],
        ["id", "val", "ts"],
    )
    out = {r.id: r.val for r in deduplicate_latest(df, ["id"], "ts").collect()}
    assert out == {"a": 2, "b": 9}


def test_running_total_and_rank(spark):
    df = spark.createDataFrame(
        [("x", "2024-01-01", 10), ("x", "2024-01-02", 5), ("x", "2024-01-03", 20)],
        ["grp", "d", "amt"],
    )
    rows = running_total(df, ["grp"], "d", "amt").orderBy("d").collect()
    assert [r.running_total for r in rows] == [10, 15, 35]
    top = rank_within(df, ["grp"], "amt").filter("rnk = 1").collect()
    assert top[0].amt == 20


def test_quality_report(spark):
    df = spark.createDataFrame(
        [(1, 50), (2, None), (3, 999)],
        ["id", "score"],
    )
    rep = quality_report(df, not_null=["score"], ranges={"score": (0, 100)})
    assert rep["score_nulls"] == 1
    assert rep["score_out_of_range"] == 1  # 999 is out; null isn't counted as out-of-range


def test_scd2_apply(spark):
    cols = ["cust_id", "city", "valid_from", "valid_to", "is_current"]
    current = spark.createDataFrame(
        [
            ("c1", "SP", "2024-01-01", "9999-12-31", True),   # will move cities
            ("c2", "RJ", "2024-01-01", "9999-12-31", True),   # unchanged
        ],
        cols,
    )
    updates = spark.createDataFrame(
        [
            ("c1", "BH", "2024-06-01"),   # moved SP -> BH
            ("c2", "RJ", "2024-06-01"),   # same city, must NOT create a new version
            ("c3", "POA", "2024-06-01"),  # brand new customer
        ],
        ["cust_id", "city", "effective_date"],
    )

    result = scd2_apply(current, updates, key="cust_id", attrs=["city"])
    rows = result.collect()

    # c1: old SP row closed on 2024-06-01 + new current BH row
    c1 = sorted([r for r in rows if r.cust_id == "c1"], key=lambda r: r.valid_from)
    assert [(r.city, r.is_current) for r in c1] == [("SP", False), ("BH", True)]
    assert c1[0].valid_to == "2024-06-01"

    # c2: untouched, still exactly one current row
    c2 = [r for r in rows if r.cust_id == "c2"]
    assert len(c2) == 1 and c2[0].is_current and c2[0].city == "RJ"

    # c3: inserted as a current row
    c3 = [r for r in rows if r.cust_id == "c3"]
    assert len(c3) == 1 and c3[0].is_current and c3[0].valid_to == "9999-12-31"
