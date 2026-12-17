-- Consumers get one row per scenario, exclusively from the latest checkpoint.
-- A blocked latest run cannot silently fall back to a previously approved number.
with latest as (
    select * from {{ ref('mart_incidents') }}
    qualify row_number() over (partition by case_id order by step desc) = 1
)
select case_id, step, baseline_cents, published_cents as net_payment_cents,
       capture_effect, refund_effect
from latest where decision = 'release'
