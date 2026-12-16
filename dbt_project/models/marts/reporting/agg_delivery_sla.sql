-- Delivery SLA per minggu, wilayah, dan kurir. Hanya pesanan yang sudah sampai.
select
    cast(date_trunc('week', orders.order_date_wib) as date) as week_start,
    customers.region,
    orders.courier,
    count(*) as delivered_orders,
    round(avg(orders.delivery_hours), 1) as avg_delivery_hours,
    round(quantile_cont(orders.delivery_hours, 0.9), 1) as p90_delivery_hours,
    count(*) filter (where orders.is_sla_met) as sla_met_orders,
    round(sla_met_orders / delivered_orders, 4) as sla_met_rate
from {{ ref('fct_orders') }} as orders
inner join {{ ref('dim_customers') }} as customers using (customer_sk)
where orders.delivered_at_utc is not null
group by all
