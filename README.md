# Revenue Replay

Friday’s net payments looked down 20%. One late file explained $12,000 of the $20,000 gap. West recorded 80 fewer sales at an average of $100 each. **The actual decline was 8%.**

[Watch the 107-second demo](docs/demo.mp4) · [Interactive report](docs/index.html)

![The pipeline holds $80,000, publishes $92,000 after the missing file arrives, and ignores 140 duplicate events on retry.](assets/replay.svg)

Open `docs/index.html` locally and send West’s file twice. Turn off deduplication to see the raw sum reach $104,000. The published total stays at $92,000. The report runs offline from saved checkpoints. All payments are synthetic.

## Data flow

A missing file leaves no payment rows to inspect. The pipeline starts with the delivery schedule instead. Five regions across two Fridays give ten expected deliveries. A left join keeps West visible even when its file never arrives.

```mermaid
flowchart TD
    A[Payment CSVs] --> B[Python loader]
    B --> C[(DuckDB raw payments)]
    C --> D[stg_events]
    D --> E[int_reconciliation]
    F[Schedule, receipts and register totals] --> E
    E --> G[mart_incidents]
    G --> H[mart_net_payments · latest if released]
    G --> I[All checkpoints · offline replay]
```

1. [Load](pipeline.py) every delivery into DuckDB. Keep the original rows and a SHA-256 receipt for each file.
2. [Deduplicate](models/stg_events.sql) by event ID within each case, day and checkpoint. A retry counts once. Conflicting copies block publication.
3. [Reconcile](models/int_reconciliation.sql) sales and refunds separately against each register. A missing sale and a missing refund can cancel out in the net.
4. [Decide](models/mart_incidents.sql) whether both Fridays pass. The [reporting view](models/mart_net_payments.sql) reads only the latest checkpoint. A hold returns no row, even if an earlier checkpoint passed.

## Run locally

Use Python 3.12 from the repository root.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python pipeline.py
python -m unittest discover -s checks -v
python benchmark.py
```

The build generates [six incidents](fixtures.py), runs four dbt models and 11 data tests, then writes `build/payments.duckdb`, `build/evidence.json` and `docs/index.html`. The 16 Python tests run separately. [CI](.github/workflows/verify.yml) also checks that the committed report matches a fresh build.

## What the checks catch

All six incidents start at $80,000. The [benchmark](benchmark.py) scores the first decision against the expected outcome for each case.

| Release rule | Correct | Failure |
| --- | ---: | --- |
| Every file arrived | 5/6 | West sent 10 of 210 sales. |
| Every file arrived and had activity | 4/6 | Also blocked a genuine zero. |
| Counts and amounts match the registers | 6/6 | Passed all six synthetic cases. |

**Known limit.** Replace a payment ID with a new one and keep the amount unchanged. The [regression test](checks/test_reconciliation.py) confirms the aggregate checks still pass. Detecting the substitution requires an independent list of expected IDs.
