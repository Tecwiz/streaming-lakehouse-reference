{{
    config(
        post_hook=(
            ["alter table {{ this }} modify column customer_email set masking policy lakehouse.marts.mask_email"]
            if target.type == 'snowflake' else []
        )
    )
}}

{#- One row per customer, with the most recent contact details seen on any event. -#}

select
    customer_id,
    customer_email,
    min(event_time) over (partition by customer_id) as first_seen_at,
    event_time                                      as last_seen_at
from {{ ref('stg_orders__events') }}
qualify row_number() over (partition by customer_id order by event_time desc, kafka_offset desc) = 1
