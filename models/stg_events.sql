-- Replay only the deliveries visible at a given checkpoint. No future rows enter earlier views.
-- Within a store day the producer guarantees a stable event ID across all regions.
with versions as (
    select p.*, s.step,
        count(*) over event_key as copies,
        count(distinct (region, kind, amount_cents)) over event_key as variants,
        row_number() over (partition by case_id, day_key, s.step, event_id
                           order by p.batch, region, kind, amount_cents) as seq
    from {{ source('raw', 'payment') }} p
    cross join range(3) as s(step)
    where p.batch <= s.step
    window event_key as (partition by case_id, day_key, s.step, event_id)
)
select * exclude (seq)
from versions
where seq = 1
