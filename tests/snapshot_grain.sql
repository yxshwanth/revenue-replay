select case_id, step from {{ ref('mart_incidents') }} group by all having count(*) <> 1
