-- Repeat rate mingguan: dari pembeli yang belanja (pesanan tidak batal) minggu itu,
-- berapa persen yang sudah pernah belanja sebelumnya DI DALAM rentang data.
-- Minggu-minggu awal pasti rendah karena riwayat sebelum data mulai tidak ada.
with valid_orders as (
    select customer_id, order_created_at_utc, order_date_wib
    from {{ ref('fct_orders') }}
    where not is_cancelled
),

first_order as (
    select customer_id, min(order_created_at_utc) as first_order_at_utc
    from valid_orders
    group by customer_id
),

weekly_buyers as (
    select
        cast(date_trunc('week', order_date_wib) as date) as week_start,
        customer_id,
        min(order_created_at_utc) as first_order_in_week_utc
    from valid_orders
    group by all
)

select
    weekly_buyers.week_start,
    count(*) as buyers,
    count(*) filter (
        where first_order.first_order_at_utc < weekly_buyers.first_order_in_week_utc
    ) as returning_buyers,
    round(returning_buyers / buyers, 4) as repeat_rate
from weekly_buyers
inner join first_order using (customer_id)
group by weekly_buyers.week_start
