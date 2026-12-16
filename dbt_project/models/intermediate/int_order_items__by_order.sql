select
    order_id,
    count(*) as line_count,
    sum(quantity) as items_quantity,
    sum(gross_amount) as items_gross_amount,
    sum(item_discount) as items_discount_amount,
    sum(net_amount) as items_net_amount,
    max(_batch_id) as last_batch_id
from {{ ref('stg_marketplace__order_items') }}
group by order_id
