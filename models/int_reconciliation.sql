-- Grain: case, business date, expected region, checkpoint.
with actual as (
    select case_id, day_key, region, step,
        count(*) filter (kind = 'capture') as sales,
        count(*) filter (kind = 'refund') as refunds,
        sum(if(kind = 'capture', amount_cents, 0)) as gross_cents,
        sum(if(kind = 'refund', amount_cents, 0)) as refund_cents,
        sum(copies - 1) as ignored_rows,
        max(variants) > 1 as conflict
    from {{ ref('stg_events') }}
    group by all
), files as (
    select case_id, day_key, region, step, count(*) as received,
           arg_max(filename, batch) as latest_file
    from {{ source('raw','receipt') }} cross join range(3) s(step)
    where batch <= step
    group by all
), compared as (
    select e.*, s.step,
           coalesce(f.received,0) as receipts, f.latest_file,
           coalesce(a.sales,0) as sales, coalesce(a.refunds,0) as refunds,
           coalesce(a.gross_cents,0) as gross_cents,
           coalesce(a.refund_cents,0) as refund_cents,
           coalesce(a.ignored_rows,0) as ignored_rows, coalesce(a.conflict,false) as conflict,
           c.n_sales as control_sales, c.n_refunds as control_refunds,
           c.gross_cents as control_gross, c.refund_cents as control_refund
    from {{ source('raw','expected') }} e
    cross join range(3) s(step)
    left join files f using(case_id, day_key, region, step)
    left join actual a using(case_id, day_key, region, step)
    left join {{ source('raw','control') }} c using(case_id, day_key, region)
)
select *, gross_cents - refund_cents as observed_cents,
       case
         when receipts = 0 then 'missing_file'
         when control_sales is null then 'missing_control'
         when conflict then 'conflicting_id'
         when (sales, refunds) <> (control_sales, control_refunds) then 'count_mismatch'
         when (gross_cents, refund_cents) <> (control_gross, control_refund) then 'value_mismatch'
         else 'matched'
       end as check_result
from compared
