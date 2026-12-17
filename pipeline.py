"""Offline demo. Generate isolated CSV fixtures, load DuckDB, run dbt, export a report."""
import base64
import csv
import hashlib
from importlib.util import find_spec
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import duckdb
from fixtures import generate, CASES, PRIOR, CURRENT, REGIONS

ROOT = Path(__file__).resolve().parent
BUILD = ROOT / "build"
DB = BUILD / "payments.duckdb"


def ingest(db, directory):
    """Inventory actual files. A header-only delivery has a receipt but no events."""
    receipts, events = [], []
    for file in sorted(directory.glob("*_*.csv")):
        case, day, region, batch = file.stem.split("_")
        if (case not in set(CASES) or day not in (CURRENT, PRIOR)
                or region not in REGIONS or batch not in ("0", "1", "2")):
            raise ValueError(f"Unexpected file {file.name}")
        key = (case, day, region, int(batch))
        receipts.append((*key, file.name, hashlib.sha256(file.read_bytes()).hexdigest()))
        with file.open(newline="") as src:
            reader = csv.reader(src)
            if next(reader, None) != ["event_id", "kind", "amount_cents"]:
                raise ValueError(f"Unexpected schema in {file.name}")
            for eid, kind, cents in reader:
                if not eid or kind not in {"capture", "refund"} or int(cents) <= 0:
                    raise ValueError(f"Invalid event in {file.name}")
                events.append((*key, eid, kind, int(cents)))
    # The calendar of expected files is defined independently of the arrivals.
    db.execute("create schema if not exists raw")
    db.execute("""create or replace table raw.expected(
        case_id varchar, day_key date, region varchar, is_current boolean,
        primary key(case_id, day_key, region))""")
    db.executemany("insert into raw.expected values (?, ?, ?, ?)",
                   [(c, d, r, d == CURRENT) for c in CASES for d in (CURRENT, PRIOR) for r in REGIONS])
    db.execute("""create or replace table raw.control(
        case_id varchar, day_key date, region varchar, n_sales bigint not null,
        n_refunds bigint not null, gross_cents bigint not null, refund_cents bigint not null,
        primary key(case_id, day_key, region))""")
    db.execute("insert into raw.control select * from read_csv(?, header=true)",
               [str(directory / "register.csv")])
    db.execute("""create or replace table raw.receipt(
        case_id varchar, day_key date, region varchar, batch int, filename varchar, sha256 varchar,
        primary key(case_id, day_key, region, batch))""")
    if receipts:
        db.executemany("insert into raw.receipt values (?,?,?,?,?,?)", receipts)
    db.execute("""create or replace table raw.payment(
        case_id varchar, day_key date, region varchar, batch int, event_id varchar,
        kind varchar, amount_cents bigint)""")
    # Batch loading avoids one insert transaction per individual payment.
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "consolidated.csv"
        with path.open("w", newline="") as out:
            csv.writer(out).writerows(events)
        if events:
            db.execute("insert into raw.payment select * from read_csv(?, header=false, all_varchar=true)",
                       [str(path)])


def rows(db, query, args=()):
    result = db.execute(query, args)
    names = [desc[0] for desc in result.description]
    return [dict(zip(names, row)) for row in result.fetchall()]


FACES = (("Regular", 400, "normal"), ("SemiBold", 600, "normal"), ("Italic", 400, "italic"), ("Display", 800, "normal"))


def font_css():
    """Inline the subset OFL typeface so the report stays one offline file."""
    return "".join(
        f"@font-face{{font-family:'Replay Cut';font-weight:{w};font-style:{s};font-display:swap;"
        f"src:url(data:font/woff2;base64,{base64.b64encode((ROOT / 'fonts' / f'Argon-{n}.woff2').read_bytes()).decode()}) format('woff2')}}"
        for n, w, s in FACES)


def export(db):
    data = rows(db, "select * from mart_incidents order by case_id, step")
    region = rows(db, """select t.* exclude(day_key), b.sales as previous_sales,
                      b.refunds as previous_refunds, b.observed_cents as previous_cents
                      from int_reconciliation t left join int_reconciliation b
                      on t.case_id=b.case_id and t.step=b.step and t.region=b.region and not b.is_current
                      where t.is_current order by t.region""")
    for run in data:
        run["regions"] = [r for r in region if
                          (r["case_id"], r["step"]) == (run["case_id"], run["step"])]
    # Render a static snapshot with no external runtime or secrets.
    from engineering import build  # Deferred. benchmark imports this module.

    def embed(value):
        return json.dumps(value, sort_keys=True, separators=(",", ":")).replace("<", r"\u003c")
    report = ((ROOT / "report.html.in").read_text(encoding="utf8")
              .replace("__FONTS__", font_css())
              .replace("__SNAPSHOTS__", embed(data)).replace("__ENGINEERING__", embed(build(db, DB))))
    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "docs/index.html").write_text(report, encoding="utf8")
    (BUILD / "evidence.json").write_text(json.dumps(data, indent=2), encoding="utf8")
    print("\nCase | checkpoint | observed | releasable | suppressed deliveries (rows)")
    for d in data:
        amt = "HELD" if d["published_cents"] is None else f'${d["published_cents"]/100:,.0f}'
        print(f'{d["case_id"]:^4} | {d["step"]:^10} | ${d["observed_cents"]/100:>7,.0f} | '
              f'{amt:>10} | {d["ignored_rows"]}')


def main():
    BUILD.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=BUILD) as scratch:
        directory = Path(scratch)
        generate(directory)
        with duckdb.connect(str(DB)) as db:
            db.execute("begin")
            ingest(db, directory)
            db.execute("commit")
        # Keep the demo inputs available for inspection without loading older runs.
        export_dir = BUILD / "inputs"
        export_dir.mkdir(exist_ok=True)
        for file in directory.iterdir():
            file.replace(export_dir / file.name)
    exe = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    env = dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false", DBT_USE_COLORS="false")
    # The pip dbt CLI and DuckDB can share the installed Python wheel's ADBC
    # driver. Keep the manifest local and respect an operator-supplied driver.
    if sys.platform.startswith("linux") and "ADBC_DRIVER_PATH" not in env:
        driver = find_spec("_duckdb")
        if driver and driver.origin:
            folder = BUILD / "drivers"
            folder.mkdir(exist_ok=True)
            manifest = ('manifest_version = 1\nname = "DuckDB"\n'
                        f'version = "{duckdb.__version__}"\n[Driver]\n'
                        f'shared = {json.dumps(driver.origin, ensure_ascii=False)}\n'
                        'entrypoint = "duckdb_adbc_init"\n')
            (folder / "duckdb.toml").write_text(manifest, encoding="utf8")
            env["ADBC_DRIVER_PATH"] = str(folder)
    subprocess.run([str(exe) if exe.exists() else "dbt", "build", "--profiles-dir", "."],
                   cwd=ROOT, env=env, check=True)
    with duckdb.connect(str(DB), read_only=True) as db:
        export(db)
    print("Open docs/index.html in a browser.")


if __name__ == "__main__":
    main()
