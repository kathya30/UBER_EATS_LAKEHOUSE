-- One row per streamed order. Thin rename/select layer: no business logic here.
select
    order_id,
    merchant_id,
    customer_id,
    courier_id,
    coalesce(city, 'Unknown') as city,
    order_status,
    order_amount,
    placed_ts,
    placed_date,
    delivered_ts,
    minutes_to_deliver,
    sla_met,
    sla_breach_minutes
from {{ source('gold', 'fact_order_sla') }}
