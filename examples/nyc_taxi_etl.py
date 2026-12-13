"""Demo ETL DAG: NYC TLC yellow-taxi trips -> clean, partitioned Parquet -> daily aggregates.

Data: NYC Taxi & Limousine Commission trip records (public):
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

    download -> clean -> quality_gate -> daily_totals --+
                                     \\-> zone_totals ---+-> report

One run = one month (the run's logical_date). Every task is idempotent: it overwrites
its own output for that month, so retries and re-runs produce the same files.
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

# Measured on Jan 2024 (2.96M rows): passenger_count is 4.7% null, 1.3% of rows get
# rejected (negative fares, refunds). Thresholds leave headroom but catch real breakage.
MAX_NULL_RATE = {"passenger_count": 0.10, "pu_zone": 0.0, "do_zone": 0.0,
                 "fare_amount": 0.0, "total_amount": 0.0}
MAX_REJECTED_SHARE = 0.05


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
        "clean": d / "clean" / "yellow" / f"month={month}",
        "agg": d / "agg" / f"month={month}",
        "report": d / "reports" / f"{month}.json",
    }


def _replace_dir(path: Path) -> Path:
    shutil.rmtree(path, ignore_errors=True)  # overwrite = idempotent re-runs
    path.mkdir(parents=True)
    return path


@etl.task(max_attempts=5)
def download(ctx: TaskContext) -> dict:
    month = _month(ctx)
    dest = _paths(month)["raw"]
    if not dest.exists():
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(".part")
        urllib.request.urlretrieve(f"{TLC_BASE}/yellow_tripdata_{month}.parquet", tmp)
        tmp.replace(dest)  # atomic: a crash mid-download never leaves a half file at dest
    return {"path": str(dest), "bytes": dest.stat().st_size}


@etl.task(deps=["download"])
def clean(ctx: TaskContext) -> dict:
    month = _month(ctx)
    p = _paths(month)
    out = _replace_dir(p["clean"])
    start = ctx.logical_date.replace(day=1).date()
    con = duckdb.connect()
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


def check_quality(con: duckdb.DuckDBPyConnection, table: str, raw_rows: int) -> dict:
    """Data-quality gates. Raises DataQualityError listing every failed check."""
    nulls = ", ".join(f"avg(({c} IS NULL)::int) AS {c}" for c in MAX_NULL_RATE)
    row = con.execute(f"SELECT count(*) AS n, count(*) FILTER (WHERE fare_amount < 0"
                  f" OR total_amount < 0) AS negative, {nulls} FROM {table}").fetchone()
    n, negative, rates = row[0], row[1], dict(zip(MAX_NULL_RATE, row[2:], strict=True))
    failures = []
    if n == 0:
        failures.append("no rows")
    if negative:
        failures.append(f"{negative} rows with negative fare/total")
    for col, limit in MAX_NULL_RATE.items():
        if (rates[col] or 0) > limit:
            failures.append(f"{col} null rate {rates[col]:.2%} > {limit:.2%}")
    rejected = 1 - n / raw_rows if raw_rows else 1.0
    if rejected > MAX_REJECTED_SHARE:
        failures.append(f"cleaning rejected {rejected:.2%} of rows > {MAX_REJECTED_SHARE:.0%}")
    if failures:
        raise DataQualityError("; ".join(failures))
    return {"rows": n, "rejected_share": round(rejected, 4),
            "null_rates": {c: round(r or 0, 4) for c, r in rates.items()}}


@etl.task(deps=["clean"])
def quality_gate(ctx: TaskContext) -> dict:
    p = _paths(_month(ctx))
    con = duckdb.connect()
    con.execute(f"CREATE VIEW clean AS SELECT * FROM read_parquet('{p['clean']}/**/*.parquet',"
                " hive_partitioning = true)")
    raw_rows = con.execute(f"SELECT count(*) FROM read_parquet('{p['raw']}')").fetchone()[0]
    return check_quality(con, "clean", raw_rows)


def _aggregate(ctx: TaskContext, name: str, sql: str) -> dict:
    p = _paths(_month(ctx))
    p["agg"].mkdir(parents=True, exist_ok=True)
    out = p["agg"] / f"{name}.parquet"
    con = duckdb.connect()
    con.execute(f"CREATE VIEW clean AS SELECT * FROM read_parquet('{p['clean']}/**/*.parquet',"
                " hive_partitioning = true)")
    con.execute(f"COPY ({sql}) TO '{out}' (FORMAT parquet)")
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
    con = duckdb.connect()
    trips, revenue, days = con.execute(
        f"SELECT sum(trips)::BIGINT, round(sum(revenue), 2)::DOUBLE, count(*)"
        f" FROM '{p['agg']}/daily.parquet'"
    ).fetchone()
    busiest_zone, zone_trips = con.execute(
        f"SELECT pu_zone, sum(trips)::BIGINT t FROM '{p['agg']}/zones.parquet'"
        " GROUP BY pu_zone ORDER BY t DESC LIMIT 1").fetchone()
    summary = {"month": _month(ctx), "trips": trips, "revenue": revenue, "days": days,
               "busiest_pickup_zone": busiest_zone, "busiest_zone_trips": zone_trips}
    p["report"].parent.mkdir(parents=True, exist_ok=True)
    p["report"].write_text(json.dumps(summary, indent=2))
    return summary
