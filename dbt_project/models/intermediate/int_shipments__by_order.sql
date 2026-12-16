select
    order_id,
    arg_max(courier, event_at_utc) as courier,
    min(case when shipment_status = 'picked_up' then event_at_utc end) as shipped_at_utc,
    min(case when shipment_status = 'delivered' then event_at_utc end) as delivered_at_utc,
    min(case when shipment_status = 'returned' then event_at_utc end) as returned_at_utc,
    max(_batch_id) as last_batch_id
from {{ ref('stg_marketplace__shipments') }}
group by order_id
