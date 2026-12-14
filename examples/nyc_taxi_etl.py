"""Demo ETL DAG: NYC TLC yellow-taxi trips -> clean, partitioned Parquet -> daily aggregates.

Data: NYC Taxi & Limousine Commission trip records (public):
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

    download -> clean -> quality_gate -> daily_totals --+
                                     \\-> zone_totals ---+-> report

One run = one month (the run's logical_date). Every task is idempotent: it replaces its
own output for that month, so retries and re-runs produce the same files. Cleaned data is
written to a staging directory and only published after the quality gate passes, and every
file is written atomically (temp file + rename), so readers never see partial output.
"""

import json
import os
import shutil
import urllib.request
from pathlib import Path

import duckdb

from durableq.dag import DAG, TaskContext
from durableq.queue import Permanent

TLC_BASE = os.environ.get("TLC_BASE_URL", "https://d37ci6vzurychx.cloudfront.net/trip-data")

# Paused: TLC publishes each month ~2 months late, so this DAG runs via backfill or the
# dashboard's demo button, not on a cron tick.
etl = DAG("nyc_taxi_etl", schedule="@monthly", paused=True)

# Measured on Jan 2024 (2.96M raw rows): passenger_count is 4.7% null, 1.3% of fares are
# negative (refunds), and cleaning rejects 1.3% of rows. Limits leave headroom for normal
# months but catch a broken export or schema change.
MAX_RAW_NULL_RATE = {"passenger_count": 0.10, "PULocationID": 0.01, "DOLocationID": 0.01,
                     "fare_amount": 0.01, "total_amount": 0.01}
MAX_RAW_NEGATIVE_FARE_SHARE = 0.03
MAX_REJECTED_SHARE = 0.05

# Small VM: never let DuckDB take its default 80% of RAM and every core per task.
DUCKDB_MEMORY_LIMIT = os.environ.get("ETL_DUCKDB_MEMORY", "512MB")
DUCKDB_THREADS = int(os.environ.get("ETL_DUCKDB_THREADS", "2"))


class DataQualityError(Permanent):
    """Bad data: retrying won't fix it, so the task fails without retries."""


def _data_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", "data"))


def _month(ctx: TaskContext) -> str:
    return ctx.logical_date.strftime("%Y-%m")


def _paths(month: str) -> dict[str, Path]:
    d = _data_dir()
    return {
        "raw": d / "raw" / f"yellow_tripdata_{month}.parquet",
        "staging": d / "clean" / "yellow" / "_staging" / f"month={month}",
        "clean": d / "clean" / "yellow" / f"month={month}",
        "agg": d / "agg" / f"month={month}",
        "report": d / "reports" / f"{month}.json",
    }


def _duck() -> duckdb.DuckDBPyConnection:
    tmp = _data_dir() / "tmp" / "duckdb"
    tmp.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(config={"memory_limit": DUCKDB_MEMORY_LIMIT,
                                  "threads": DUCKDB_THREADS, "temp_directory": str(tmp)})


def _is_parquet(path: Path) -> bool:
    """Parquet files start and end with the magic bytes PAR1."""
    if not path.exists() or path.stat().st_size < 12:
        return False
    with path.open("rb") as f:
        head = f.read(4)
        f.seek(-4, os.SEEK_END)
        return head == b"PAR1" and f.read(4) == b"PAR1"


def _write_atomically(path: Path, write) -> None:
    """Write to a temp file next to `path`, then rename over it: readers see the old file or
    the new one, never half of one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    write(tmp)
    tmp.replace(path)


@etl.task(max_attempts=5)
def download(ctx: TaskContext) -> dict:
    month = _month(ctx)
    dest = _paths(month)["raw"]
    if not _is_parquet(dest):  # also replaces a corrupt cached file
        url = f"{TLC_BASE}/yellow_tripdata_{month}.parquet"

        def fetch(tmp: Path) -> None:
            # timeout: a stalled connection fails the attempt instead of hanging forever
            # (the heartbeat would otherwise keep the lease alive indefinitely).
            with urllib.request.urlopen(url, timeout=60) as resp, tmp.open("wb") as out:
                shutil.copyfileobj(resp, out)
            if not _is_parquet(tmp):
                tmp.unlink()
                raise RuntimeError(f"{url} did not return a Parquet file")

        _write_atomically(dest, fetch)
    return {"path": str(dest), "bytes": dest.stat().st_size}


@etl.task(deps=["download"])
def clean(ctx: TaskContext) -> dict:
    """Clean into a staging directory. Nothing is published until quality_gate passes."""
    p = _paths(_month(ctx))
    out = p["staging"]
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    start = ctx.logical_date.replace(day=1).date()
    con = _duck()
    con.execute(f"""
        CREATE TEMP VIEW raw AS SELECT * FROM read_parquet('{p["raw"]}');
        COPY (
            SELECT CAST(tpep_pickup_datetime AS DATE) AS pickup_date,
                   tpep_pickup_datetime AS pickup_at, tpep_dropoff_datetime AS dropoff_at,
                   passenger_count, trip_distance,
                   PULocationID AS pu_zone, DOLocationID AS do_zone,
                   fare_amount, tip_amount, total_amount
            FROM raw
            -- TLC files contain stray rows from other months, refunds (negative amounts)
            -- and impossible trips; drop them.
            WHERE tpep_pickup_datetime >= DATE '{start}'
              AND tpep_pickup_datetime < DATE '{start}' + INTERVAL 1 MONTH
              AND tpep_dropoff_datetime >= tpep_pickup_datetime
              AND trip_distance >= 0 AND fare_amount >= 0 AND total_amount >= 0
        ) TO '{out}' (FORMAT parquet, PARTITION_BY (pickup_date));
    """)
    raw_rows = con.execute("SELECT count(*) FROM raw").fetchone()[0]
    clean_rows = con.execute(
        f"SELECT count(*) FROM read_parquet('{out}/**/*.parquet')").fetchone()[0]
    return {"raw_rows": raw_rows, "clean_rows": clean_rows,
            "partitions": len(list(out.glob("pickup_date=*")))}


def check_quality(con: duckdb.DuckDBPyConnection, clean_table: str, raw_table: str) -> dict:
    """Data-quality gates. Raises DataQualityError listing every failed check.

    Source checks run on the raw data (cleaning removes bad rows, so checking them after
    cleaning could never fail); output checks run on the cleaned data."""
    nulls = ", ".join(f"avg(({c} IS NULL)::int)" for c in MAX_RAW_NULL_RATE)
    row = con.execute(f"SELECT count(*), avg((fare_amount < 0)::int), {nulls}"
                      f" FROM {raw_table}").fetchone()
    raw_rows, negative_share = row[0], row[1] or 0
    null_rates = {c: r or 0 for c, r in zip(MAX_RAW_NULL_RATE, row[2:], strict=True)}
    clean_rows, clean_negative = con.execute(
        f"SELECT count(*), count(*) FILTER (WHERE fare_amount < 0 OR total_amount < 0)"
        f" FROM {clean_table}").fetchone()

    failures = []
    if clean_rows == 0:
        failures.append("no rows")
    if clean_negative:  # cleaning must have removed these: a bug if any are left
        failures.append(f"{clean_negative} rows with negative fare/total after cleaning")
    for col, limit in MAX_RAW_NULL_RATE.items():
        if null_rates[col] > limit:
            failures.append(f"{col} null rate {null_rates[col]:.2%} > {limit:.2%}")
    if negative_share > MAX_RAW_NEGATIVE_FARE_SHARE:
        failures.append(f"negative fares {negative_share:.2%} of raw rows"
                        f" > {MAX_RAW_NEGATIVE_FARE_SHARE:.0%}")
    rejected = 1 - clean_rows / raw_rows if raw_rows else 1.0
    if rejected > MAX_REJECTED_SHARE:
        failures.append(f"cleaning rejected {rejected:.2%} of rows > {MAX_REJECTED_SHARE:.0%}")
    if failures:
        raise DataQualityError("; ".join(failures))
    return {"rows": clean_rows, "rejected_share": round(rejected, 4),
            "raw_negative_fare_share": round(negative_share, 4),
            "raw_null_rates": {c: round(r, 4) for c, r in null_rates.items()}}


def _publish(staging: Path, final: Path) -> None:
    """Swap the staged directory into place. The window where `final` is missing is two
    renames long; the previous good output is only deleted after the new one is in place.
    ponytail: two zombie attempts of the same month could still race on these renames;
    fencing protects the job row, not the files (a per-month lock file would fix it)."""
    old = final.with_name(final.name + ".old")
    shutil.rmtree(old, ignore_errors=True)
    if final.exists():
        final.rename(old)
    staging.rename(final)
    shutil.rmtree(old, ignore_errors=True)


@etl.task(deps=["clean"])
def quality_gate(ctx: TaskContext) -> dict:
    """Check the staged output and publish it only if every check passes."""
    p = _paths(_month(ctx))
    con = _duck()
    con.execute(f"CREATE VIEW clean AS SELECT * FROM read_parquet('{p['staging']}/**/*.parquet',"
                " hive_partitioning = true)")
    con.execute(f"CREATE VIEW raw AS SELECT * FROM read_parquet('{p['raw']}')")
    result = check_quality(con, "clean", "raw")
    _publish(p["staging"], p["clean"])
    return result


def _aggregate(ctx: TaskContext, name: str, sql: str) -> dict:
    p = _paths(_month(ctx))
    out = p["agg"] / f"{name}.parquet"
    con = _duck()
    con.execute(f"CREATE VIEW clean AS SELECT * FROM read_parquet('{p['clean']}/**/*.parquet',"
                " hive_partitioning = true)")
    _write_atomically(out, lambda tmp: con.execute(f"COPY ({sql}) TO '{tmp}' (FORMAT parquet)"))
    return {"path": str(out), "rows": con.execute(f"SELECT count(*) FROM '{out}'").fetchone()[0]}


@etl.task(deps=["quality_gate"])
def daily_totals(ctx: TaskContext) -> dict:
    return _aggregate(ctx, "daily", """
        SELECT pickup_date, count(*) AS trips, round(sum(total_amount), 2) AS revenue,
               round(avg(fare_amount), 2) AS avg_fare, round(avg(trip_distance), 2) AS avg_miles
        FROM clean GROUP BY pickup_date ORDER BY pickup_date""")


@etl.task(deps=["quality_gate"])
def zone_totals(ctx: TaskContext) -> dict:
    return _aggregate(ctx, "zones", """
        SELECT pickup_date, pu_zone, count(*) AS trips, round(sum(total_amount), 2) AS revenue
        FROM clean GROUP BY pickup_date, pu_zone ORDER BY pickup_date, pu_zone""")


@etl.task(deps=["daily_totals", "zone_totals"])
def report(ctx: TaskContext) -> dict:
    p = _paths(_month(ctx))
    con = _duck()
    trips, revenue, days = con.execute(
        f"SELECT sum(trips)::BIGINT, round(sum(revenue), 2)::DOUBLE, count(*)"
        f" FROM '{p['agg']}/daily.parquet'").fetchone()
    busiest_zone, zone_trips = con.execute(
        f"SELECT pu_zone, sum(trips)::BIGINT t FROM '{p['agg']}/zones.parquet'"
        " GROUP BY pu_zone ORDER BY t DESC LIMIT 1").fetchone()
    summary = {"month": _month(ctx), "trips": trips, "revenue": revenue, "days": days,
               "busiest_pickup_zone": busiest_zone, "busiest_zone_trips": zone_trips}
    _write_atomically(p["report"], lambda tmp: tmp.write_text(json.dumps(summary, indent=2)))
    return summary
