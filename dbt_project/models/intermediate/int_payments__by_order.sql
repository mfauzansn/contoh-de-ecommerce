select
    order_id,
    arg_max(payment_method, event_at_utc) as payment_method,
    arg_max(payment_provider, event_at_utc) as payment_provider,
    arg_max(payment_status, event_at_utc) as last_payment_status,
    min(case when payment_status = 'settled' then event_at_utc end) as settled_at_utc,
    max(case when payment_status = 'settled' then amount else 0 end) as settled_amount,
    max(case when payment_status = 'refunded' then amount else 0 end) as refunded_amount,
    max(_batch_id) as last_batch_id
from {{ ref('stg_marketplace__payments') }}
group by order_id
