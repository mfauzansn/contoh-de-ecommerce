with source as (
    select * from {{ source('raw', 'products') }}
)

select
    product_id,
    trim(product_name) as product_name,
    category_id,
    price,
    {{ parse_iso_utc('updated_at') }} as updated_at_utc,
    _batch_id
from source
qualify row_number() over (partition by product_id, updated_at order by _batch_id) = 1
