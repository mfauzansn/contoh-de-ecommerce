{{ config(severity='warn') }}
-- Pesanan yang data pelanggannya belum tiba di sumber (late-arriving dimension).
-- Wajar ada beberapa di drop terakhir; fct_orders mencobanya lagi di run berikutnya.
-- Kalau jumlahnya terus naik dari hari ke hari, ada yang salah di feed pelanggan.
select order_id, customer_id, order_created_at_utc
from {{ ref('fct_orders') }}
where customer_sk = 'unknown'
