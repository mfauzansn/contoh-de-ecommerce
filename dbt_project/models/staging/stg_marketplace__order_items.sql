with source as (
    select * from {{ source('raw', 'order_items') }}
)

select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    item_discount,
    quantity * unit_price as gross_amount,
    quantity * unit_price - item_discount as net_amount,
    {{ parse_iso_utc('created_at') }} as created_at_utc,
    _batch_id
from source
qualify row_number() over (partition by order_item_id order by _batch_id) = 1
