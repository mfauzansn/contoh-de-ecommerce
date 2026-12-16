-- Keadaan terakhir tiap pelanggan, dipakai sebagai input snapshot SCD2.
-- Urutan memakai updated_at (waktu kejadian), bukan urutan kedatangan: record lama
-- yang datang terlambat tidak boleh menimpa alamat yang lebih baru.
with latest as (
    select *
    from {{ ref('stg_marketplace__customers') }}
    qualify row_number() over (
        partition by customer_id order by updated_at_utc desc, _batch_id desc
    ) = 1
),

provinces as (
    select province, region, sla_days, upper(province) as province_key
    from {{ ref('provinces') }}
)

select
    latest.customer_id,
    latest.city,
    provinces.province,
    provinces.region,
    provinces.sla_days,
    latest.signup_at_utc,
    latest.updated_at_utc
from latest
left join provinces using (province_key)
