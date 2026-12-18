{{
    config(
        post_hook="alter table {{ this }} alter column customer_email add masked with (function = 'email()')"
    )
}}

{#-
  One row per customer, with the most recent contact details seen on any event.
  Each build replaces the table, which drops any mask set by hand, so the post-hook sets it every time.
  Workspace Admins, Members and Contributors still see real values; other readers see aXXX@XXXX.com.
-#}

with ranked as (

    select
        customer_id,
        customer_email,
        min(event_time) over (partition by customer_id)                                     as first_seen_at,
        event_time                                                                          as last_seen_at,
        row_number() over (partition by customer_id order by event_time desc, event_id desc) as recency
    from {{ ref('stg_orders__events') }}

)

select
    customer_id,
    customer_email,
    first_seen_at,
    last_seen_at
from ranked
where recency = 1
