-- A partial or unbalanced period must never expose a business attribution.
select * from {{ ref('mart_incidents') }}
where (decision = 'hold' and
          (published_cents is not null or capture_effect is not null or refund_effect is not null))
   or (decision = 'release' and (published_cents is null or not baseline_pass or not current_pass
       or capture_effect is null or refund_effect is null or matched <> expected
       or published_cents - baseline_cents <> capture_effect + refund_effect))
