-- Mitra logistik mengirim jam lokal WIB tanpa offset ("2026-01-07 14:22:05").
-- Disimpan dua-duanya supaya jelas: *_wib untuk dibaca orang, *_utc untuk dihitung.
with source as (
    select * from {{ source('raw', 'shipments') }}
),

parsed as (
    select
        shipment_id,
        order_id,
        upper(courier) as courier,
        lower(status) as shipment_status,
        cast(event_time as timestamp) as event_at_wib,
        event_time,
        _batch_id
    from source
)

select
    shipment_id,
    order_id,
    courier,
    shipment_status,
    event_at_wib,
    {{ wib_to_utc('event_at_wib') }} as event_at_utc,
    _batch_id
from parsed
qualify row_number() over (
    partition by shipment_id, shipment_status, event_time order by _batch_id
) = 1
