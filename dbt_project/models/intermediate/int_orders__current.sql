-- Status terakhir tiap pesanan + waktu tiap milestone.
-- Event datang tidak berurutan (late-arriving), jadi status terakhir ditentukan
-- oleh updated_at, bukan oleh batch mana yang paling akhir masuk.
with events as (
    select * from {{ ref('stg_marketplace__orders') }}
),

latest as (
    select *
    from events
    qualify row_number() over (
        partition by order_id order by updated_at_utc desc, _batch_id desc
    ) = 1
),

milestones as (
    select
        order_id,
        min(created_at_utc) as created_at_utc,
        min(case when order_status = 'paid' then updated_at_utc end) as paid_at_utc,
        min(case when order_status = 'cancelled' then updated_at_utc end) as cancelled_at_utc,
        min(case when order_status = 'refunded' then updated_at_utc end) as refunded_at_utc,
        max(_batch_id) as last_batch_id
    from events
    group by order_id
)

select
    latest.order_id,
    latest.customer_id,
    latest.order_status,
    latest.status_reason,
    milestones.created_at_utc,
    milestones.paid_at_utc,
    milestones.cancelled_at_utc,
    milestones.refunded_at_utc,
    latest.shipping_fee,
    latest.voucher_discount,
    milestones.last_batch_id
from latest
inner join milestones using (order_id)
