-- Grain: satu baris per item pesanan. Dibangun ulang penuh tiap run (murah di skala ini);
-- atribut pesanan (status, tanggal, pelanggan) diambil dari fct_orders.
select
    items.order_item_id,
    items.order_id,
    orders.customer_sk,
    products.product_sk,
    orders.order_date_wib,
    items.product_id,
    items.quantity,
    items.unit_price,
    items.item_discount,
    items.gross_amount,
    items.net_amount,
    orders.order_status,
    orders.is_cancelled
from {{ ref('stg_marketplace__order_items') }} as items
inner join {{ ref('fct_orders') }} as orders using (order_id)
left join {{ ref('dim_products') }} as products using (product_id)
