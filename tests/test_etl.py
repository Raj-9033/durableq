import json
from datetime import UTC, datetime

import duckdb
import pytest

from durableq import dag as dags
from examples import nyc_taxi_etl as etl
from tests.conftest import running_worker, wait_until

JAN = datetime(2024, 1, 1, tzinfo=UTC)


def _write_tlc_month(path, *, null_passenger_share=0.0):
    """A synthetic TLC file with known answers. Day d of January has d valid trips, each
    $10 total in zone 100 + d % 3, plus 9 bad rows that cleaning must drop."""
    con = duckdb.connect()
    con.execute(f"""
        CREATE TABLE t AS
        SELECT TIMESTAMP '2024-01-01 08:00' + (d - 1) * INTERVAL 1 DAY AS tpep_pickup_datetime,
               TIMESTAMP '2024-01-01 08:20' + (d - 1) * INTERVAL 1 DAY AS tpep_dropoff_datetime,
               CASE WHEN random() < {null_passenger_share} THEN NULL ELSE 1 END::BIGINT
                   AS passenger_count,
               2.5 AS trip_distance, (100 + d % 3)::INT AS PULocationID, 200 AS DOLocationID,
               8.0 AS fare_amount, 1.0 AS tip_amount, 10.0 AS total_amount
        FROM range(1, 32) days(d), range(0, 31) k(i) WHERE i < d;
        INSERT INTO t  -- refunds (negative amounts)
        SELECT TIMESTAMP '2024-01-05 09:00', TIMESTAMP '2024-01-05 09:10', 1, 1.0, 100, 200,
               -8.0, 0, -10.0 FROM range(5);
        INSERT INTO t  -- stray rows from February
        SELECT TIMESTAMP '2024-02-02 09:00', TIMESTAMP '2024-02-02 09:10', 1, 1.0, 100, 200,
               8.0, 0, 10.0 FROM range(3);
        INSERT INTO t VALUES  -- dropoff before pickup
            (TIMESTAMP '2024-01-07 09:00', TIMESTAMP '2024-01-07 08:00', 1, 1.0, 100, 200,
             8.0, 0, 10.0);
    """)
    con.execute(f"COPY t TO '{path}' (FORMAT parquet)")


@pytest.fixture
def tlc(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setattr(etl, "TLC_BASE", source.as_uri())  # "download" via file://
    return source / "yellow_tripdata_2024-01.parquet", tmp_path / "data"


def _run_etl(conn):
    run, _ = dags.create_run(conn, etl.etl, JAN)
    with running_worker({"dag_task": dags.run_task}, concurrency=4):
        wait_until(lambda: conn.execute("SELECT status FROM dag_runs WHERE id = %s",
                                        (run["id"],)).fetchone()["status"] != "running",
                   timeout=30)
    return conn.execute("SELECT status FROM dag_runs WHERE id = %s",
                        (run["id"],)).fetchone()["status"]


def test_etl_produces_partitioned_parquet_and_correct_aggregates(conn, tlc):
    source, data = tlc
    _write_tlc_month(source)
    assert _run_etl(conn) == "succeeded"

    partitions = sorted(p.name for p in (data / "clean/yellow/month=2024-01").iterdir())
    assert len(partitions) == 31 and partitions[0] == "pickup_date=2024-01-01"
    con = duckdb.connect()
    daily = con.execute(f"SELECT * FROM '{data}/agg/month=2024-01/daily.parquet'").fetchall()
    assert len(daily) == 31 and daily[9][1:3] == (10, 100.0)  # Jan 10: 10 trips, $100
    report = json.loads((data / "reports/2024-01.json").read_text())
    assert report == {"month": "2024-01", "trips": 496, "revenue": 4960.0, "days": 31,
                      "busiest_pickup_zone": 101, "busiest_zone_trips": 176}

    gate = conn.execute(
        "SELECT result FROM jobs WHERE task_name = 'quality_gate'").fetchone()["result"]
    assert gate["rows"] == 496 and gate["rejected_share"] == round(9 / 505, 4)


def test_quality_gate_failure_fails_the_run(conn, tlc):
    source, data = tlc
    _write_tlc_month(source, null_passenger_share=0.3)
    assert _run_etl(conn) == "failed"
    gate = conn.execute(
        "SELECT status, attempts, last_error FROM jobs WHERE task_name = 'quality_gate'"
    ).fetchone()
    assert gate["status"] == "failed" and gate["attempts"] == 1  # no pointless retries
    assert "passenger_count null rate" in gate["last_error"]
    assert not (data / "reports/2024-01.json").exists()  # downstream never ran


def test_quality_checks_catch_negative_fares_and_empty_tables():
    con = duckdb.connect()
    con.execute("CREATE TABLE clean (passenger_count INT, pu_zone INT, do_zone INT,"
                " fare_amount DOUBLE, total_amount DOUBLE)")
    with pytest.raises(etl.DataQualityError, match="no rows"):
        etl.check_quality(con, "clean", raw_rows=0)
    con.execute("INSERT INTO clean VALUES (1, 1, 1, -5, -5), (1, 1, 1, 5, 5)")
    with pytest.raises(etl.DataQualityError, match="1 rows with negative fare"):
        etl.check_quality(con, "clean", raw_rows=2)
