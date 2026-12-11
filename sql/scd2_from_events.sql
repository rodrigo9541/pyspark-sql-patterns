-- rodrigo9541 · 2026-08-12
-- Diario de bordo: SCD2 sem MERGE, so com LEAD(). A sacada: a data de inicio da
-- PROXIMA versao e a data de fim da atual. A ultima versao de cada cliente nao
-- tem proxima, entao e a vigente. Elegante e rapido. Me orgulho desse aqui. :)

-- Build an SCD Type 2 dimension from a stream of change events.
select
    cust_id,
    city,
    effective_date as valid_from,
    coalesce(
        lead(effective_date) over (partition by cust_id order by effective_date),
        date '9999-12-31'
    ) as valid_to,
    lead(effective_date) over (partition by cust_id order by effective_date) is null as is_current
from customer_events
order by cust_id, valid_from
