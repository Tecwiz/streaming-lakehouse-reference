-- Fails if any order shipped before it was paid.
select order_id, paid_at, shipped_at
from {{ ref('fct_orders') }}
where shipped_at is not null
  and paid_at is not null
  and shipped_at < paid_at
