-- Tiap pelanggan: versi-versinya tidak boleh tumpang tindih dan hanya satu yang current.
with versions as (
    select
        customer_id,
        customer_sk,
        valid_from_utc,
        valid_to_utc,
        is_current,
        lead(valid_from_utc) over (partition by customer_id order by valid_from_utc) as next_from
    from {{ ref('dim_customers') }}
    where customer_sk != 'unknown'
),

overlapping_versions as (
    select customer_id, 'overlap' as problem
    from versions
    where next_from is not null and next_from < valid_to_utc
),

current_count as (
    select customer_id, 'current != 1' as problem
    from versions
    group by customer_id
    having count(*) filter (where is_current) != 1
)

select * from overlapping_versions
union all
select * from current_count
