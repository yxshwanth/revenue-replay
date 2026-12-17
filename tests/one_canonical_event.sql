select case_id, day_key, step, event_id
from {{ ref('stg_events') }}
group by all having count(*) <> 1
