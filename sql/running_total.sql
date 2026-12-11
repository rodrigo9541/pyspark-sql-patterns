-- rodrigo9541 · 2026-08-11
-- Diario de bordo: soma acumulada por cliente. Parece bobo, mas quem nunca
-- errou o "rows between unbounded preceding and current row" que atire a primeira
-- pedra. Deixei explicito de proposito pra ninguem (eu) errar de novo.

-- Cumulative amount per customer, oldest to newest.
select
    customer,
    ts,
    amount,
    sum(amount) over (
        partition by customer
        order by ts
        rows between unbounded preceding and current row
    ) as running_total
from sales
order by customer, ts
