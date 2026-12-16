{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

-- Ref di dalam blok is_incremental() tidak terbaca parser dbt, jadi ditulis sebagai petunjuk:
-- depends_on: {{ ref('stg_marketplace__orders') }}
-- depends_on: {{ ref('stg_marketplace__order_items') }}
-- depends_on: {{ ref('stg_marketplace__payments') }}
-- depends_on: {{ ref('stg_marketplace__shipments') }}

-- Grain: satu baris per pesanan.
--
-- Incremental: yang dihitung ulang hanya pesanan yang
--   (a) punya event baru di orders/order_items/payments/shipments sejak batch terakhir,
--   (b) dibuat dalam N hari terakhir (lookback, untuk perubahan dimensi yang telat), atau
--   (c) dulu belum ketemu pelanggannya (customer_sk = 'unknown').
-- Lalu baris lamanya dihapus dan diganti (delete+insert per order_id).

with

{% if is_incremental() %}
watermark as (
    select
        coalesce(max(_last_batch_id), 0) as max_batch_id,
        max(order_created_at_utc) as max_created_at_utc
    from {{ this }}
),

changed_orders as (
    select order_id from {{ ref('stg_marketplace__orders') }}
    where _batch_id > (select max_batch_id from watermark)
    union
    select order_id from {{ ref('stg_marketplace__order_items') }}
    where _batch_id > (select max_batch_id from watermark)
    union
    select order_id from {{ ref('stg_marketplace__payments') }}
    where _batch_id > (select max_batch_id from watermark)
    union
    select order_id from {{ ref('stg_marketplace__shipments') }}
    where _batch_id > (select max_batch_id from watermark)
    union
    select order_id from {{ this }}
    where order_created_at_utc
        >= (select max_created_at_utc from watermark)
            - interval {{ var('fct_orders_lookback_days') }} day
    union
    select order_id from {{ this }} where customer_sk = 'unknown'
),
{% endif %}

orders as (
    select * from {{ ref('int_orders__current') }}
    {% if is_incremental() %}
    where order_id in (select order_id from changed_orders)
    {% endif %}
),

joined as (
    select
        orders.*,
        items.line_count,
        items.items_quantity,
        items.items_gross_amount,
        items.items_discount_amount,
        items.items_net_amount,
        payments.payment_method,
        payments.payment_provider,
        payments.settled_at_utc,
        payments.refunded_amount,
        shipments.courier,
        shipments.shipped_at_utc,
        shipments.delivered_at_utc,
        shipments.returned_at_utc,
        customers.customer_sk,
        customers.sla_days,
        greatest(
            orders.last_batch_id,
            coalesce(items.last_batch_id, 0),
            coalesce(payments.last_batch_id, 0),
            coalesce(shipments.last_batch_id, 0)
        ) as _last_batch_id
    from orders
    left join {{ ref('int_order_items__by_order') }} as items using (order_id)
    left join {{ ref('int_payments__by_order') }} as payments using (order_id)
    left join {{ ref('int_shipments__by_order') }} as shipments using (order_id)
    -- Point-in-time join: versi pelanggan yang berlaku saat pesanan dibuat.
    left join {{ ref('dim_customers') }} as customers
        on orders.customer_id = customers.customer_id
        and orders.created_at_utc >= customers.valid_from_utc
        and orders.created_at_utc < customers.valid_to_utc
),

final as (
    select
        order_id,
        coalesce(customer_sk, 'unknown') as customer_sk,
        customer_id,
        cast({{ utc_to_wib('created_at_utc') }} as date) as order_date_wib,
        created_at_utc as order_created_at_utc,
        order_status,
        status_reason,
        order_status = 'cancelled' as is_cancelled,
        order_status = 'refunded' as is_refunded,
        payment_method,
        payment_provider,
        coalesce(line_count, 0) as line_count,
        coalesce(items_quantity, 0) as items_quantity,
        coalesce(items_gross_amount, 0) as items_gross_amount,
        coalesce(items_discount_amount, 0) as items_discount_amount,
        coalesce(items_net_amount, 0) as items_net_amount,
        shipping_fee,
        voucher_discount,
        coalesce(items_net_amount, 0) + shipping_fee - voucher_discount as order_total_amount,
        -- GMV: nilai barang dari pesanan yang tidak batal. Pesanan yang masih menunggu
        -- pembayaran ikut dihitung, dan keluar dari GMV kalau nanti batal.
        case when order_status = 'cancelled' then 0 else coalesce(items_net_amount, 0) end
            as gmv_amount,
        case
            when order_status in ('cancelled', 'refunded') then 0
            else coalesce(items_net_amount, 0)
        end as net_gmv_amount,
        coalesce(refunded_amount, 0) as refunded_amount,
        coalesce(paid_at_utc, settled_at_utc) as paid_at_utc,
        -- Jam mulai SLA: saat dibayar, atau saat dibuat untuk COD.
        case when payment_method = 'COD' then created_at_utc else paid_at_utc end
            as sla_start_at_utc,
        courier,
        shipped_at_utc,
        delivered_at_utc,
        returned_at_utc,
        cancelled_at_utc,
        refunded_at_utc,
        sla_days,
        _last_batch_id,
        -- Penanda run dbt yang terakhir menulis baris ini: bukti mana yang dihitung ulang.
        '{{ invocation_id }}' as _dbt_invocation_id,
        cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S") }}' as timestamp) as _dbt_loaded_at
    from joined
)

select
    *,
    round(date_diff('minute', sla_start_at_utc, delivered_at_utc) / 60.0, 1) as delivery_hours,
    case
        when delivered_at_utc is null or sla_days is null then null
        else date_diff('minute', sla_start_at_utc, delivered_at_utc) <= sla_days * 24 * 60
    end as is_sla_met
from final
