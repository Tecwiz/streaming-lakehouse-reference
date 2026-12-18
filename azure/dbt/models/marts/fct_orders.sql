{#- One row per order with its current status and lifecycle timestamps, built from the event stream. -#}

with events as (

    select * from {{ ref('stg_orders__events') }}

),

latest as (

    select
        *,
        row_number() over (partition by order_id order by event_time desc, event_id desc) as recency
    from events

),

lifecycle as (

    select
        order_id,
        min(case when event_type = 'CREATED'   then event_time end) as created_at,
        min(case when event_type = 'PAID'      then event_time end) as paid_at,
        min(case when event_type = 'SHIPPED'   then event_time end) as shipped_at,
        min(case when event_type = 'CANCELLED' then event_time end) as cancelled_at,
        count(*)                                                    as event_count
    from events
    group by order_id

)

select
    latest.order_id,
    latest.customer_id,
    latest.event_type                                         as current_status,
    latest.currency,
    latest.total_amount,
    latest.item_count,
    latest.channel,
    lifecycle.created_at,
    lifecycle.paid_at,
    lifecycle.shipped_at,
    lifecycle.cancelled_at,
    datediff(minute, lifecycle.paid_at, lifecycle.shipped_at) as minutes_paid_to_shipped,
    lifecycle.event_count,
    latest.event_time                                         as last_event_at
from latest
inner join lifecycle
    on latest.order_id = lifecycle.order_id
where latest.recency = 1
