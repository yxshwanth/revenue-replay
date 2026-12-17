-- Diagnostic view. Decompose the change into captures and refunds only after both days pass.
with daily as (
    select case_id, is_current, step,
           count(*) as expected, count(*) filter(receipts > 0) as arrived,
           count(*) filter(check_result = 'matched') as matched,
           sum(ignored_rows) as ignored_rows,
           sum(sales) as sales, sum(refunds) as refunds,
           sum(gross_cents) as gross_cents, sum(refund_cents) as refund_cents,
           sum(observed_cents) as observed_cents
    from {{ ref('int_reconciliation') }}
    group by all
), compared as (
    select c.* exclude (is_current),
           b.observed_cents as baseline_cents, b.sales as baseline_sales,
           b.refunds as baseline_refunds, b.gross_cents as baseline_gross,
           b.refund_cents as baseline_refund,
           b.matched = b.expected and b.expected = 5 as baseline_pass,
           c.matched = c.expected and c.expected = 5 as current_pass
    from daily c join daily b using (case_id, step)
    where c.is_current and not b.is_current
)
select *,
    if(baseline_pass and current_pass, 'release', 'hold') as decision,
    if(baseline_pass and current_pass, observed_cents, null) as published_cents,
    if(baseline_pass and current_pass, gross_cents - baseline_gross, null) as capture_effect,
    if(baseline_pass and current_pass, baseline_refund - refund_cents, null) as refund_effect
from compared
