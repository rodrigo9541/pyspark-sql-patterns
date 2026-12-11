-- rodrigo9541 · 2026-08-10
-- Diario de bordo: o dedup classico em SQL puro. row_number() particionado e
-- pronto, fica so a versao mais nova de cada id. Uso isso quase todo dia.

-- Keep only the latest row per id (dedup by recency).
select id, customer, amount, ts
from (
    select id, customer, amount, ts,
           row_number() over (partition by id order by ts desc) as rn
    from sales
)
where rn = 1
