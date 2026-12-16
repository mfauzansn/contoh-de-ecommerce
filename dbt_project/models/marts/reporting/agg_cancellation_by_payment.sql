-- Cancellation rate per metode bayar per minggu (minggu pesanan dibuat, WIB).
select
    cast(date_trunc('week', order_date_wib) as date) as week_start,
    coalesce(payment_method, '(belum ada)') as payment_method,
    count(*) as orders_placed,
    count(*) filter (where is_cancelled) as orders_cancelled,
    count(*) filter (where status_reason = 'payment_expired') as cancelled_payment_expired,
    count(*) filter (where is_cancelled and status_reason = 'buyer_cancelled') as cancelled_by_buyer,
    count(*) filter (where status_reason = 'cod_rejected') as cancelled_cod_rejected,
    round(orders_cancelled / orders_placed, 4) as cancellation_rate
from {{ ref('fct_orders') }}
group by all
