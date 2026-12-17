"""Evaluate three rules against predeclared business expectations on initial snapshots."""
from pipeline import DB, rows
import duckdb

# F has a valid zero file. E has a file that was truncated. Both have zero West net.
EXPECTED = dict(A=True, B=False, C=False, D=True, E=False, F=True)


RULES = [
    ("Release if every file arrived", lambda r: r["arrived"] == r["expected"]),
    ("Also require nonzero activity", lambda r: r["arrived"] == r["expected"] and r["active"] == r["expected"]),
    ("Reconcile counts and amounts", lambda r: r["decision"] == "release"),
]


def score(items):
    assert sorted(r["case_id"] for r in items) == sorted(EXPECTED)
    for label, rule in RULES:
        bad = [r for r in items if bool(rule(r)) != EXPECTED[r["case_id"]]]
        released = [r["case_id"] for r in bad if rule(r)]
        held = [r["case_id"] for r in bad if not rule(r)]
        yield label, len(items)-len(bad), released, held


def initial(db):
    return rows(db, """
        select m.case_id, m.arrived, m.expected, m.decision,
            count(*) filter (r.sales+r.refunds>0) as active
        from mart_incidents m join int_reconciliation r using(case_id, step)
        where m.step=0 and r.is_current group by all order by case_id
    """)


def benchmark(db):
    return list(score(initial(db)))


if __name__ == "__main__":
    with duckdb.connect(str(DB), read_only=True) as db:
        print("Six designed fixtures. Results apply only to these regression cases.")
        print("Rule                              Correct   False release   False hold")
        for rule, correct, released, held in benchmark(db):
            print(f"{rule:<34}{correct}/6       {','.join(released) or '-':<16}{','.join(held) or '-'}")
