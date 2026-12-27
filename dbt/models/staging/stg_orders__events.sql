{{
    config(
        unique_key='event_id',
        incremental_strategy=('merge' if target.type == 'snowflake' else 'delete+insert'),
        cluster_by=(['event_date'] if target.type == 'snowflake' else none)
    )
}}

{#-
  Typed, de-duplicated order events.
  - Producer retries can write the same event twice at different offsets: keep the first by Kafka
    partition and offset for each event_id.
  - Incremental runs re-read a short look-back window to pick up late-arriving events.
-#}

with source as (

    select * from {{ source('landing', 'orders_events_v1') }}

    {% if is_incremental() %}
    where {{ var('kafka_timestamp_column') }} >= (
        select {{ hours_before(var('lookback_hours'), 'max(kafka_timestamp)') }} from {{ this }}
    )
    {% endif %}

),

typed as (

    select
        cast(event_id as varchar)                    as event_id,
        upper(cast(event_type as varchar))           as event_type,
        {{ ts_tz('event_time') }}                    as event_time,
        cast(order_id as varchar)                    as order_id,
        cast(customer_id as varchar)                 as customer_id,
        lower(cast(customer_email as varchar))       as customer_email,
        upper(cast(currency as varchar))             as currency,
        {{ money('total_amount') }}                  as total_amount,
        cast(item_count as integer)                  as item_count,
        cast(channel as varchar)                     as channel,
        {{ var('kafka_partition_column') }}          as kafka_partition,
        {{ var('kafka_offset_column') }}             as kafka_offset,
        {{ var('kafka_timestamp_column') }}          as kafka_timestamp
    from source

),

deduplicated as (

    select *
    from typed
    qualify row_number() over (
        partition by event_id
        order by kafka_partition, kafka_offset
    ) = 1

)

select
    *,
    {{ day_of('event_time') }} as event_date
from deduplicated
