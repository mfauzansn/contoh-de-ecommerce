-- GMV harian per provinsi (tanggal WIB, provinsi domisili pelanggan saat pesanan dibuat).
select
    orders.order_date_wib,
    coalesce(customers.province, '(belum diketahui)') as province,
    coalesce(customers.region, '(belum diketahui)') as region,
    count(*) as orders_placed,
    count(*) filter (where not orders.is_cancelled) as orders_not_cancelled,
    sum(orders.gmv_amount) as gmv_amount,
    sum(orders.net_gmv_amount) as net_gmv_amount
from {{ ref('fct_orders') }} as orders
left join {{ ref('dim_customers') }} as customers using (customer_sk)
group by all
