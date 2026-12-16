-- Dimensi produk SCD Type 1: nama dan harga selalu versi terbaru.
-- Harga saat transaksi tersimpan di fct_order_items (unit_price), jadi riwayat harga
-- di dimensi tidak dibutuhkan untuk pertanyaan bisnis repo ini.
with latest as (
    select *
    from {{ ref('stg_marketplace__products') }}
    qualify row_number() over (
        partition by product_id order by updated_at_utc desc, _batch_id desc
    ) = 1
)

select
    md5(latest.product_id) as product_sk,
    latest.product_id,
    latest.product_name,
    latest.category_id,
    categories.category_name,
    latest.price as current_price,
    latest.updated_at_utc
from latest
left join {{ ref('categories') }} as categories using (category_id)
