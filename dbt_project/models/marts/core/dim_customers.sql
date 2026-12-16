-- Dimensi pelanggan SCD Type 2, dibangun dari snapshot.
-- Versi pertama tiap pelanggan dibuka sejak 1900-01-01 supaya pesanan yang dibuat sebelum
-- snapshot pertama tetap mendapat pasangan. Baris 'unknown' menampung pesanan yang
-- pelanggannya belum tiba di sumber (late-arriving dimension).
with snapshot as (
    select
        *,
        row_number() over (partition by customer_id order by dbt_valid_from) as version_number
    from {{ ref('snp_customers') }}
)

select
    dbt_scd_id as customer_sk,
    customer_id,
    city,
    province,
    region,
    sla_days,
    signup_at_utc,
    version_number,
    case
        when version_number = 1 then timestamp '1900-01-01'
        else dbt_valid_from
    end as valid_from_utc,
    coalesce(dbt_valid_to, timestamp '9999-12-31') as valid_to_utc,
    dbt_valid_to is null as is_current
from snapshot

union all

select
    'unknown' as customer_sk,
    'unknown' as customer_id,
    null as city,
    null as province,
    null as region,
    null as sla_days,
    null as signup_at_utc,
    0 as version_number,
    timestamp '1900-01-01' as valid_from_utc,
    timestamp '9999-12-31' as valid_to_utc,
    true as is_current
