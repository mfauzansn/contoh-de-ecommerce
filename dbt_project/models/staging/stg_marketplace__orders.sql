-- Satu baris per perubahan status pesanan. Event yang dikirim dua kali
-- (di drop yang sama atau drop berikutnya) dibuang di sini.
with source as (
    select * from {{ source('raw', 'orders') }}
)

select
    order_id,
    customer_id,
    lower(status) as order_status,
    status_reason,
    {{ parse_iso_utc('created_at') }} as created_at_utc,
    {{ parse_iso_utc('updated_at') }} as updated_at_utc,
    shipping_fee,
    voucher_discount,
    _batch_id
from source
qualify row_number() over (
    partition by order_id, status, updated_at order by _batch_id
) = 1
