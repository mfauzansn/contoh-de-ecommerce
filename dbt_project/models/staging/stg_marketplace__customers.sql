-- Satu baris per versi record pelanggan (customer_id + updated_at). Duplikat persis dibuang.
with source as (
    select * from {{ source('raw', 'customers') }}
)

select
    customer_id,
    trim(city) as city,
    trim(province) as province_raw,
    upper(trim(province)) as province_key,
    {{ parse_iso_utc('signup_at') }} as signup_at_utc,
    {{ parse_iso_utc('updated_at') }} as updated_at_utc,
    _batch_id,
    _drop_date
from source
qualify row_number() over (partition by customer_id, updated_at order by _batch_id) = 1
