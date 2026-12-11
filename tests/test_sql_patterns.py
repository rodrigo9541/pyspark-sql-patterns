# rodrigo9541 · 2026-08-14
# Diario de bordo: os mesmos padroes, agora em SQL, testados no DuckDB. Rodo o
# arquivo .sql de verdade (nao uma copia) contra uns dados semente e confiro.
# Padrao que eu adotei: se vai pro repo, tem teste. Sem excecao.
from pathlib import Path

import duckdb

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"


def read_sql(name: str) -> str:
    return (SQL_DIR / name).read_text(encoding="utf-8")


def test_dedup_latest():
    con = duckdb.connect(":memory:")
    con.execute(
        """
        create table sales as select * from (values
            (1, 'ana', 10.0, timestamp '2024-01-01 09:00'),
            (1, 'ana', 12.0, timestamp '2024-02-01 09:00'),
            (2, 'bob', 7.0,  timestamp '2024-01-01 09:00')
        ) as t(id, customer, amount, ts)
        """
    )
    rows = {r[0]: r[2] for r in con.execute(read_sql("dedup_latest.sql")).fetchall()}
    assert rows == {1: 12.0, 2: 7.0}  # kept the newer row for id 1


def test_running_total():
    con = duckdb.connect(":memory:")
    con.execute(
        """
        create table sales as select * from (values
            (1, 'ana', 10.0, timestamp '2024-01-01'),
            (2, 'ana', 5.0,  timestamp '2024-01-02'),
            (3, 'ana', 20.0, timestamp '2024-01-03')
        ) as t(id, customer, amount, ts)
        """
    )
    totals = [r[3] for r in con.execute(read_sql("running_total.sql")).fetchall()]
    assert totals == [10.0, 15.0, 35.0]


def test_scd2_from_events():
    con = duckdb.connect(":memory:")
    con.execute(
        """
        create table customer_events as select * from (values
            ('c1', 'SP',  date '2024-01-01'),
            ('c1', 'BH',  date '2024-06-01'),
            ('c2', 'RJ',  date '2024-01-01')
        ) as t(cust_id, city, effective_date)
        """
    )
    rows = con.execute(read_sql("scd2_from_events.sql")).fetchall()
    by = {(r[0], r[1]): r for r in rows}
    # c1's SP version is closed the day its BH version starts, and isn't current.
    assert str(by[("c1", "SP")][3]) == "2024-06-01"
    assert by[("c1", "SP")][4] is False
    assert by[("c1", "BH")][4] is True
    # c2 has a single, still-current version.
    assert by[("c2", "RJ")][4] is True
    assert str(by[("c2", "RJ")][3]) == "9999-12-31"
