-- Test ini membaca beberapa model; meta di bawah memberi tahu Dagster model mana pemiliknya.
{{ config(meta={'dagster': {'ref': {'name': 'fct_orders'}}}) }}
-- Penjaga model incremental: setelah run, fct_orders harus sama dengan hasil hitung penuh
-- dari intermediate. Kalau incremental melewatkan update yang datang terlambat, test ini gagal.
with expected as (
    select
        o.order_id,
        o.order_status,
        coalesce(i.items_net_amount, 0) as items_net_amount
    from {{ ref('int_orders__current') }} as o
    left join {{ ref('int_order_items__by_order') }} as i using (order_id)
),

actual as (
    select order_id, order_status, items_net_amount from {{ ref('fct_orders') }}
)

select
    coalesce(e.order_id, a.order_id) as order_id,
    e.order_status as expected_status,
    a.order_status as actual_status,
    e.items_net_amount as expected_net,
    a.items_net_amount as actual_net
from expected as e
full outer join actual as a using (order_id)
where e.order_id is null
    or a.order_id is null
    or e.order_status != a.order_status
    or e.items_net_amount != a.items_net_amount
