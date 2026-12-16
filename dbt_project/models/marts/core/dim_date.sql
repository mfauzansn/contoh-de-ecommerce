-- Kalender WIB. Rentangnya dihitung dari data, bukan diketik.
with bounds as (
    select
        min(cast({{ utc_to_wib('created_at_utc') }} as date)) - 7 as first_day,
        max(cast({{ utc_to_wib('created_at_utc') }} as date)) + 30 as last_day
    from {{ ref('stg_marketplace__orders') }}
),

days as (
    select cast(unnest(generate_series(first_day, last_day, interval 1 day)) as date) as date_day
    from bounds
)

select
    date_day,
    year(date_day) as year,
    month(date_day) as month,
    day(date_day) as day_of_month,
    isodow(date_day) as iso_day_of_week,
    case isodow(date_day)
        when 1 then 'Senin' when 2 then 'Selasa' when 3 then 'Rabu' when 4 then 'Kamis'
        when 5 then 'Jumat' when 6 then 'Sabtu' else 'Minggu'
    end as day_name_id,
    cast(date_trunc('week', date_day) as date) as week_start,
    isodow(date_day) >= 6 as is_weekend
from days
