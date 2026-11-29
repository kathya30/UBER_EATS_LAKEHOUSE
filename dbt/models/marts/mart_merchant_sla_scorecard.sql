-- One row per merchant: volume, cancellations and delivery-SLA performance of streamed orders.
-- SLA rates are computed on DELIVERED orders only (a cancelled order has no delivery time).
with orders as (

    select * from {{ ref('stg_order_sla') }}

),

per_merchant as (

    select
        merchant_id,
        count(*)                                                        as orders_placed,
        count_if(order_status = 'Delivered')                            as delivered_orders,
        count_if(order_status = 'Cancelled')                            as cancelled_orders,
        count_if(order_status = 'Delivered' and sla_met)                as sla_met_orders,
        sum(case when order_status = 'Delivered' then order_amount end) as delivered_revenue,
        round(avg(case when order_status = 'Delivered' then minutes_to_deliver end), 2) as avg_minutes_to_deliver,
        round(percentile_approx(case when order_status = 'Delivered' then minutes_to_deliver end, 0.95), 2) as p95_minutes_to_deliver
    from orders
    group by merchant_id

)

select
    p.merchant_id,
    m.merchant_name,
    m.current_status,
    m.current_rating,
    p.orders_placed,
    p.delivered_orders,
    p.cancelled_orders,
    p.sla_met_orders,
    round(p.cancelled_orders / p.orders_placed, 4)                      as cancel_rate,
    round(p.sla_met_orders / nullif(p.delivered_orders, 0), 4)          as sla_met_rate,
    p.delivered_revenue,
    p.avg_minutes_to_deliver,
    p.p95_minutes_to_deliver
from per_merchant p
left join {{ ref('stg_merchants_current') }} m using (merchant_id)
