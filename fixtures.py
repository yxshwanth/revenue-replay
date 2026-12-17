"""Create two independent input streams from the same synthetic store day.

The store closes its register *before* we damage, delay or replay a payment file.
No diagnosis, scenario label or target disposition is sent to the models.
"""
import csv
from pathlib import Path

REGIONS = ("Central", "East", "North", "South", "West")
PRIOR, CURRENT = "2026-04-10", "2026-04-17"
CASES = "ABCDEF"


def register(case, day, region):
    """Return the producer's capture and refund counts. All amounts are USD cents."""
    if day == CURRENT:
        if case == "A":
            return 170, 10
        if case == "C" and region == "West":
            return 130, 10
        if case == "D":
            return 210, 50
        if case == "F" and region == "West":
            return 0, 0
    return 210, 10


def export_file(path, region, captures, refunds):
    with path.open("w", newline="") as handle:
        out = csv.writer(handle)
        out.writerow(["event_id", "kind", "amount_cents"])
        for kind, count in [("capture", captures), ("refund", refunds)]:
            for i in range(count):
                # Each pair totals $200. IDs survive retransmission.
                out.writerow([f"{region}-{kind}-{i:03d}", kind, (7200, 12800)[i % 2]])


def generate(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    with (root / "register.csv").open("w", newline="") as handle:
        control = csv.writer(handle)
        control.writerow(["case_id", "day_key", "region", "n_sales", "n_refunds",
                          "gross_cents", "refund_cents"])
        for case in CASES:
            for day in (PRIOR, CURRENT):
                for region in REGIONS:
                    n, r = register(case, day, region)
                    control.writerow([case, day, region, n, r, n*10000, r*10000])
                    is_west = day == CURRENT and region == "West"
                    delayed = is_west and case in "BC"
                    partial = is_west and case == "E"
                    def emit(batch, rows):
                        export_file(root / f"{case}_{day}_{region}_{batch}.csv", region, rows, r)
                    if not delayed:
                        emit(0, 10 if partial else n)
                    if delayed or partial:
                        emit(1, n)  # Recover just one region and date.
                        emit(2, n)  # Redeliver exactly the same file to exercise idempotency.
