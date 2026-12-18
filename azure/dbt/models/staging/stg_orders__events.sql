{#-
  Typed, de-duplicated order events (T-SQL for Fabric Warehouse).
  - Producer retries can send the same event twice: keep the first copy Event Hubs received for each
    event_id. Event Hubs offsets are not written to the lakehouse, so the enqueued time decides.
  - Rebuilt in full on each run. The AWS path uses an incremental merge; see ADR 0011.
  - If Eventstream does not add the metadata columns, set both vars to '' and the first copy is
    chosen by partition and enqueued time being null, which still keeps exactly one row per event_id.
  - event_time arrives as an ISO 8601 string in UTC. Eventstream may also infer it as a timestamp, so
    it is turned into text first and read as datetime2 either way.
-#}

with source as (

    select * from {{ source('landing', 'orders_events') }}

),

typed as (

    select
        cast(event_id as varchar(64))                                             as event_id,
        upper(cast(event_type as varchar(16)))                                    as event_type,
        try_cast(left(replace(cast(event_time as varchar(40)), 'T', ' '), 23) as datetime2(3)) as event_time,
        cast(order_id as varchar(32))                                             as order_id,
        cast(customer_id as varchar(32))                                          as customer_id,
        lower(cast(customer_email as varchar(256)))                               as customer_email,
        upper(cast(currency as varchar(3)))                                       as currency,
        cast(total_amount as decimal(18, 2))                                      as total_amount,
        cast(item_count as int)                                                   as item_count,
        cast(channel as varchar(16))                                              as channel,
        {% if var('partition_column') -%}
        cast({{ var('partition_column') }} as varchar(16))                        as eventhubs_partition,
        {%- else -%}
        cast(null as varchar(16))                                                 as eventhubs_partition,
        {%- endif %}
        {% if var('enqueued_time_column') -%}
        cast({{ var('enqueued_time_column') }} as datetime2(6))                   as enqueued_at
        {%- else -%}
        cast(null as datetime2(6))                                                as enqueued_at
        {%- endif %}
    from source

),

ranked as (

    select
        *,
        row_number() over (partition by event_id order by enqueued_at, eventhubs_partition) as copy_number
    from typed

)

select
    event_id,
    event_type,
    event_time,
    order_id,
    customer_id,
    customer_email,
    currency,
    total_amount,
    item_count,
    channel,
    eventhubs_partition,
    enqueued_at,
    cast(event_time as date) as event_date
from ranked
where copy_number = 1
