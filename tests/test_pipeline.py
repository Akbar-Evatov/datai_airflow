import datetime as dt
import os
from decimal import Decimal
from pathlib import Path

import pytest

from urbancart import files, report, transform, warehouse

LANDING = Path(__file__).resolve().parents[1] / "data" / "landing"
D = dt.date.fromisoformat
DSN = os.environ.get("URBANCART_TEST_DSN")


def _reset_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS urbancart CASCADE")
    conn.commit()
    warehouse.create_tables(conn)


@pytest.mark.skipif(not DSN, reason="set URBANCART_TEST_DSN to run the database tests")
def test_summary_quality_and_report():
    import psycopg2

    conn = psycopg2.connect(DSN)
    try:
        _reset_schema(conn)
        day = D("2026-12-06")
        exp = files.expected_stores(LANDING, day)
        found = files.list_sales_files(LANDING, day)
        catalog = transform.load_catalog(LANDING)
        batches = {
            s: transform.read_sales_file(p, day, catalog)
            for s, p in found.items()
            if s in set(exp)
        }
        warehouse.load_sales(conn, day, batches)
        assert warehouse.check_quality(conn, day, 0.05) == []

        warehouse.build_daily_summary(conn, day)
        warehouse.build_daily_summary(conn, day)

        rep = report.build_report(conn, day, exp, found)
        assert rep["business_date"] == "2026-12-06"
        assert rep["missing_stores"] == ["S04"]
        assert rep["rows_loaded"] == 11142
        assert rep["rows_rejected"] == 95
        assert rep["duplicates"] == 0
        assert rep["net_amount"] == "868830033.48"
    finally:
        conn.close()


@pytest.mark.skipif(not DSN, reason="set URBANCART_TEST_DSN to run the database tests")
def test_quality_gate_flags_bad_day_and_empty_day():
    import psycopg2

    conn = psycopg2.connect(DSN)
    try:
        _reset_schema(conn)
        assert warehouse.check_quality(conn, D("2026-12-20"), 0.05) == ["NO_DATA"]

        day = D("2026-12-07")
        exp = set(files.expected_stores(LANDING, day))
        found = files.list_sales_files(LANDING, day)
        catalog = transform.load_catalog(LANDING)
        batches = {
            s: transform.read_sales_file(p, day, catalog)
            for s, p in found.items()
            if s in exp
        }
        warehouse.load_sales(conn, day, batches)
        assert warehouse.check_quality(conn, day, 0.05) == ["HIGH_REJECTS:S08"]

        empty_day = D("2026-12-21")
        warehouse.load_sales(conn, empty_day, {"S01": transform.Batch(file_name="S01.csv")})
        warehouse.build_daily_summary(conn, empty_day)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT receipts, items, gross_amount, refunds_amount, net_amount "
                "FROM urbancart.daily_store_sales WHERE business_date = %s",
                (empty_day,),
            )
            assert cur.fetchone() == (
                0,
                Decimal("0.000"),
                Decimal("0.00"),
                Decimal("0.00"),
                Decimal("0.00"),
            )
    finally:
        conn.close()
