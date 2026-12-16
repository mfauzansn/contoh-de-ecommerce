-- Test ini membaca beberapa model; meta di bawah memberi tahu Dagster model mana pemiliknya.
{{ config(meta={'dagster': {'ref': {'name': 'fct_orders'}}}) }}
-- GMV di fact pesanan harus sama dengan jumlah nilai item pesanan yang tidak batal.
with from_orders as (
    select sum(gmv_amount) as gmv from {{ ref('fct_orders') }}
),

from_items as (
    select sum(net_amount) as gmv from {{ ref('fct_order_items') }} where not is_cancelled
)

select from_orders.gmv as gmv_orders, from_items.gmv as gmv_items
from from_orders, from_items
where from_orders.gmv != from_items.gmv
