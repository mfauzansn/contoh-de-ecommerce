-- Barang tidak mungkin sampai sebelum dipesan. Kalau gagal, biasanya konversi zona waktu
-- (WIB vs UTC) di stg_marketplace__shipments salah arah.
select order_id, order_created_at_utc, shipped_at_utc, delivered_at_utc
from {{ ref('fct_orders') }}
where shipped_at_utc < order_created_at_utc
    or delivered_at_utc < shipped_at_utc
