select a.case_id from {{ ref('mart_incidents') }} a join {{ ref('mart_incidents') }} b using(case_id)
where a.step = 1 and b.step = 2 and
    (a.gross_cents, a.refund_cents, a.sales, a.refunds, a.published_cents)
    is distinct from (b.gross_cents, b.refund_cents, b.sales, b.refunds, b.published_cents)
