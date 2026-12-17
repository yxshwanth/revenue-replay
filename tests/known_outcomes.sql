-- Expected outcomes are defined independently of the SQL models.
with reference(case_id, first_decision, final_cents, repeated_rows) as (
    values ('A','release',8000000,0), ('B','hold',10000000,220), ('C','hold',9200000,140),
           ('D','release',8000000,0), ('E','hold',10000000,240), ('F','release',8000000,0)
), checkpoints as (
    select case_id, step, if(step = 0, first_decision, 'release') as wanted,
           if(step = 0, 8000000, final_cents) as target_cents, repeated_rows
    from reference cross join range(3) s(step)
)
select * from checkpoints full outer join {{ ref('mart_incidents') }} using(case_id, step)
where decision is distinct from wanted or observed_cents is distinct from target_cents
   or baseline_cents is distinct from 10000000 or (step = 2 and repeated_rows <> ignored_rows)
