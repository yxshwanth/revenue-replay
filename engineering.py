"""Build the report's engineering evidence from the same run that produced the numbers.

Everything here is read from DuckDB, the dbt manifest and results, or the model files.
A broken invariant raises, so the page cannot describe a pipeline it did not run.
"""
import ast
import hashlib
import json
import re
import shutil
import tempfile
from pathlib import Path

import duckdb
from benchmark import EXPECTED, RULES, initial
from fixtures import CURRENT

ROOT = Path(__file__).resolve().parent

SOURCES = {
    "raw.expected": ("case, day, region", "Which regional files are owed, including closed stores."),
    "raw.control": ("case, day, region", "The store register's counts and cents, closed before any fault."),
    "raw.receipt": ("case, day, region, batch", "One row per delivered file with its SHA-256."),
    "raw.payment": ("one delivered event", "Every capture and refund row, repeats included."),
}

DBT_GUARDS = {
    "known_outcomes": "Independent oracle. Every case and checkpoint must reach its predeclared decision, net and duplicate count.",
    "no_double_count": "Redelivering the same files at checkpoint 2 must not change any amount or count from checkpoint 1.",
    "one_canonical_event": "After deduplication each event ID appears exactly once per case, day and checkpoint.",
    "snapshot_grain": "mart_incidents holds exactly one row per case and checkpoint.",
    "validated_publication": "A held row never exposes an amount or attribution. A released row must balance to the change.",
}

PY_GUARDS = {
    "test_publication.test_release_rules": "Only reconciliation makes the expected decision on all six incidents.",
    "test_publication.test_missing_store_stays_visible": "West remains visible even when its file is missing.",
    "test_publication.test_hold_hides_attribution": "A hold withholds the amount and both components of the change.",
    "test_publication.test_same_drop_different_causes": "Cases A and D separate fewer sales from higher refunds.",
    "test_publication.test_partial_delivery_overlap": "Recovery counts each event once, including rows in the partial file.",
    "test_publication.test_latest_checkpoint": "The reporting view returns the final verified amount for each incident.",
    "test_reconciliation.test_cancelling_errors": "A +1 cent error on a capture and a refund leaves the net unchanged. The register still blocks it.",
    "test_reconciliation.test_conflicting_retransmission_blocks_even_when_old_copy_was_good": "A repeated ID with a different amount blocks release, even after a good copy.",
    "test_reconciliation.test_documented_limit_identity_substitution": "Negative control. An equal-value ID swap still passes today, and the test says so.",
    "test_reconciliation.test_duplicate_is_idempotent": "Doubling every row changes the duplicate count and leaves the published amount alone.",
    "test_reconciliation.test_incomplete_baseline": "A missing prior-day file withholds the amount and every attribution.",
    "test_reconciliation.test_multiple_recoveries": "Cases B, C and E hold first, then publish the verified amount at both later checkpoints.",
    "test_reconciliation.test_no_future_leakage": "A checkpoint never sees rows delivered later.",
    "test_reconciliation.test_receipt_not_enough": "E (partial file) holds and F (true zero) releases, though both West files net to zero.",
    "test_reconciliation.test_schema_drift": "A file with the wrong header stops ingestion.",
    "test_reconciliation.test_source_control_missing": "A missing register row holds the report and publishes nothing.",
}


ARCH = [
    {"id": "fixtures", "name": "Fixtures", "files": ["fixtures.py"],
     "job": "Generates six synthetic incidents. Each has a store register closed before any fault, then replays as three deliveries.",
     "inputs": "Nothing. The output is deterministic.", "outputs": "One CSV per case, Friday, region and delivery.",
     "stops": "Never. It only writes files."},
    {"id": "ingest", "name": "Ingest", "files": ["pipeline.py"],
     "job": "Validates every file name, header and row, then loads DuckDB in one transaction. Each file gets a SHA-256 receipt.",
     "inputs": "The CSV files.", "outputs": "raw.expected, raw.control, raw.receipt and raw.payment.",
     "stops": "An unexpected file name, a wrong header or an invalid row. Nothing reaches the models."},
    {"id": "duckdb", "name": "DuckDB", "files": [],
     "job": "Holds the raw tables exactly as delivered, repeats included. The models build their tables beside them.",
     "inputs": "The four raw tables.", "outputs": "Staging, intermediate and mart tables.",
     "stops": "Raw rows are never deleted or edited. Staging ignores repeats instead."},
    {"id": "dbt", "name": "dbt models", "files": ["models"],
     "job": "Four SQL models in a chain. Staging deduplicates, reconciliation checks each region against its register, one model decides, one publishes.",
     "inputs": "raw.*", "outputs": "stg_events, int_reconciliation, mart_incidents, mart_net_payments.",
     "stops": "A failing test fails dbt build, and pipeline.py stops before it writes a report."},
    {"id": "gates", "name": "Gates", "files": ["tests", "checks", "benchmark.py"],
     "job": "dbt tests run inside the build. Python tests replay cases and a negative control. The benchmark scores three release rules against an independent oracle.",
     "inputs": "Model outputs and the oracle of expected decisions.", "outputs": "Pass or fail for every check.",
     "stops": "The run, when a dbt test fails. CI, when a Python test fails."},
    {"id": "report", "name": "Report", "files": ["engineering.py", "report.html.in"],
     "job": "Reads the dbt manifest and run results, then writes one static HTML file. It raises if the page would describe something the run did not do.",
     "inputs": "Snapshots, dbt manifest and run results, model files.", "outputs": "docs/index.html, one file with its fonts embedded.",
     "stops": "Duplicate accounting that does not add up, or a file this page names that is missing."},
    {"id": "ci", "name": "CI", "files": [".github/workflows/verify.yml"],
     "job": "Reruns the build and the Python tests on every push, then fails if the committed report differs from what the pipeline just produced.",
     "inputs": "A push or pull request.", "outputs": "A green or red check.",
     "stops": "The check fails when docs/index.html is not the pipeline's own output."},
]

VERDICTS = {
    "missing_file": "Did the file arrive?",
    "missing_control": "Does the store register exist?",
    "conflicting_id": "Did one event ID arrive with two different values?",
    "count_mismatch": "Do sale and refund counts match the register?",
    "value_mismatch": "Do dollar amounts match the register?",
}

def q(db, sql, args=()):
    cur = db.execute(sql, args)
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def test_name(unique_id):
    """test.<project>.<name>[.<10-hex hash>] to <name>."""
    return re.sub(r"\.[0-9a-f]{10}$", "", unique_id).split(".", 2)[2]


def dbt_graph():
    manifest = json.loads((ROOT / "target/manifest.json").read_text(encoding="utf8"))
    results = json.loads((ROOT / "target/run_results.json").read_text(encoding="utf8"))
    status = {r["unique_id"]: r["status"] for r in results["results"]}
    nodes = manifest["nodes"]
    models = {u: n for u, n in nodes.items() if n["resource_type"] == "model"}
    depth = {}

    def height(uid):
        if uid not in depth:
            parents = [p for p in nodes[uid]["depends_on"]["nodes"] if p in models]
            depth[uid] = 1 + max((height(p) for p in parents), default=-1)
        return depth[uid]

    order = sorted(models, key=lambda u: (height(u), u))
    tests = []
    for uid, node in sorted(nodes.items()):
        if node["resource_type"] != "test":
            continue
        name = test_name(uid)
        meta = node.get("test_metadata") or {}
        column = node.get("column_name")
        guard = DBT_GUARDS.get(name)
        if guard is None and meta.get("name") in {"not_null", "unique"}:
            guard = f"{column} is never null." if meta["name"] == "not_null" else f"{column} has no repeated value."
        if guard is None and meta.get("name") == "accepted_values":
            guard = f"{column} is only release or hold."
        if guard is None:
            raise SystemExit(f"Add a plain-language guard for dbt test {name}.")
        sql_file = ROOT / "tests" / f"{name}.sql"
        tests.append({
            "name": name, "guard": guard, "kind": "generic" if node.get("attached_node") else "singular",
            "models": [p.split(".")[-1] for p in node["depends_on"]["nodes"] if p in models],
            "status": status.get(uid, "not run"),
            "sql": sql_file.read_text(encoding="utf8") if sql_file.exists() else None})
    models_out = []
    for uid in order:
        n = models[uid]
        models_out.append({
            "name": n["name"], "layer": n["name"].split("_")[0],
            "file": f"models/{n['name']}.sql",
            "sql": (ROOT / "models" / f"{n['name']}.sql").read_text(encoding="utf8"),
            "parents": [p.split(".", 2)[-1] if p.startswith("source.") else p.split(".")[-1]
                        for p in n["depends_on"]["nodes"]],
            "tests": [t["name"] for t in tests if n["name"] in t["models"]]})
    return models_out, tests


def python_tests():
    found = []
    for path in sorted((ROOT / "checks").glob("test_*.py")):
        for cls in ast.walk(ast.parse(path.read_text(encoding="utf8"))):
            if isinstance(cls, ast.ClassDef):
                for fn in cls.body:
                    if isinstance(fn, ast.FunctionDef) and fn.name.startswith("test_"):
                        found.append(f"{path.stem}.{fn.name}")
    if sorted(found) != sorted(PY_GUARDS):
        raise SystemExit(f"PY_GUARDS is out of step with checks/: {sorted(set(found) ^ set(PY_GUARDS))}")
    return [{"name": n.split(".")[1], "file": n.split(".")[0], "guard": PY_GUARDS[n]} for n in sorted(found)]


def steps(db):
    records = q(db, """
        select m.case_id, m.step, m.decision, m.published_cents, m.observed_cents,
               m.sales, m.refunds, m.gross_cents, m.refund_cents, m.ignored_rows,
          (select count(*) from raw.payment p where p.case_id = m.case_id and p.batch <= m.step) as delivered,
          (select count(*) from stg_events s where s.case_id = m.case_id and s.step = m.step) as canonical,
          (select count(*) from raw.receipt r where r.case_id = m.case_id and r.batch <= m.step) as files
        from mart_incidents m order by case_id, step""")
    for rec in records:
        branch = q(db, "select check_result, count(*) as n from int_reconciliation "
                       "where case_id=? and step=? group by all", [rec["case_id"], rec["step"]])
        rec["branches"] = {b["check_result"]: b["n"] for b in branch}
        rec["region_days"] = sum(rec["branches"].values())
        rec["blockers"] = q(db, """select strftime(day_key, '%b %d') as day, region, check_result as result
            from int_reconciliation where case_id=? and step=? and check_result <> 'matched'
            order by day_key desc, region""", [rec["case_id"], rec["step"]])
        if rec["delivered"] - rec["canonical"] != rec["ignored_rows"]:
            raise SystemExit(f"Duplicate accounting differs for {rec['case_id']} step {rec['step']}.")
        fields = ["decision", "published_cents", "observed_cents", "sales", "refunds", "gross_cents", "refund_cents"]
        rec["digest"] = hashlib.sha256(json.dumps([rec[f] for f in fields]).encode()).hexdigest()[:12]
        for drop in ("sales", "refunds", "gross_cents", "refund_cents", "ignored_rows"):
            rec.pop(drop)
    return records


def benchmark_grid(db):
    items = initial(db)
    grid = []
    for label, rule in RULES:
        cells = {r["case_id"]: {"release": bool(rule(r)), "right": bool(rule(r)) == EXPECTED[r["case_id"]]}
                 for r in items}
        grid.append({"rule": label, "cells": cells, "correct": sum(c["right"] for c in cells.values())})
    return {"expected": {c: ("release" if v else "hold") for c, v in EXPECTED.items()}, "rules": grid}


def known_limit(db_path, live):
    """Run the documented substitution on a throwaway copy and report what the checks do."""
    event = "West-capture-000"
    with tempfile.TemporaryDirectory() as tmp:
        copy = Path(tmp) / Path(db_path).name
        shutil.copyfile(db_path, copy)
        with duckdb.connect(str(copy)) as db:
            read = "select decision, published_cents from mart_incidents where case_id='A' and step=0"
            before = q(db, read)[0]
            db.execute("update raw.payment set event_id='replacement-id' "
                       "where case_id='A' and day_key=? and event_id=?", [CURRENT, event])
            after = q(db, read)[0]
    expected = next(r for r in live if r["case_id"] == "A" and r["step"] == 0)
    if (before["decision"], before["published_cents"]) != (expected["decision"], expected["published_cents"]):
        raise SystemExit("The throwaway copy does not match the live database.")
    return {"event": event, "replacement": "replacement-id", "before": before, "after": after}


def architecture():
    for part in ARCH:
        for name in part["files"]:
            if not (ROOT / name).exists():
                raise SystemExit(f"The architecture names a file that is missing: {name}")
    workflow = (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf8")
    return {"parts": ARCH, "ci": re.findall(r"^\s*(?:- )?run: (.+)$", workflow, re.M)}


def cascade():
    """The check order is read from the model, so the page cannot describe a different one."""
    sql = (ROOT / "models/int_reconciliation.sql").read_text(encoding="utf8")
    found = re.findall(r"when (.+?) then '(\w+)'", sql)
    if [v for _, v in found] != list(VERDICTS):
        raise SystemExit(f"int_reconciliation checks changed: {[v for _, v in found]}")
    return [{"verdict": v, "predicate": p.strip(), "question": VERDICTS[v]} for p, v in found]


def build(db, db_path):
    models, dbt_tests = dbt_graph()
    snapshots = steps(db)
    raw = [{"name": n, "grain": g, "job": j, "rows": db.execute(f"select count(*) from {n}").fetchone()[0]}
           for n, (g, j) in SOURCES.items()]
    return {"raw": raw, "models": models, "dbt_tests": dbt_tests, "py_tests": python_tests(),
            "steps": snapshots, "benchmark": benchmark_grid(db), "limit": known_limit(db_path, snapshots),
            "arch": architecture(), "cascade": cascade()}
