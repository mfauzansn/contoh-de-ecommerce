-- Payment gateway mengirim waktu sebagai epoch milidetik (UTC).
with source as (
    select * from {{ source('raw', 'payments') }}
)

select
    payment_id,
    order_id,
    method as payment_method_raw,
    {{ normalize_payment_method('method') }} as payment_method,
    provider as payment_provider,
    lower(status) as payment_status,
    amount,
    epoch_ms(event_time_ms) as event_at_utc,
    _batch_id
from source
qualify row_number() over (
    partition by payment_id, status, event_time_ms order by _batch_id
) = 1
