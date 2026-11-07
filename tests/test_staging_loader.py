"""Tests for time_dimension.py and staging_loader.py that do not need MySQL."""
import os
import sys
from datetime import date, datetime
from decimal import Decimal

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import config as cfg  # noqa: E402
import staging_loader as sl  # noqa: E402
from time_dimension import DIM_TIME_COLUMNS, hours_between, time_key, time_parts, time_rows  # noqa: E402

PROJECT = os.path.join(os.path.dirname(__file__), "..")
EXCEL = os.path.join(PROJECT, "Data", "raw", "Online Retail.xlsx")


# ------------------------------------------------------------------ time dimension
@pytest.mark.parametrize("ts, season, half, quarter", [
    (datetime(2010, 12, 1, 8), "Winter", "H2", 4),
    (datetime(2011, 2, 28, 23), "Winter", "H1", 1),
    (datetime(2011, 3, 1, 0), "Spring", "H1", 1),
    (datetime(2011, 5, 31, 12), "Spring", "H1", 2),
    (datetime(2011, 6, 1, 0), "Summer", "H1", 2),
    (datetime(2011, 6, 30, 23), "Summer", "H1", 2),
    (datetime(2011, 7, 1, 0), "Summer", "H2", 3),
    (datetime(2011, 8, 31, 0), "Summer", "H2", 3),
    (datetime(2011, 9, 1, 0), "Fall", "H2", 3),
    (datetime(2011, 11, 30, 0), "Fall", "H2", 4),
    (datetime(2011, 12, 9, 12), "Winter", "H2", 4),
])
def test_season_half_quarter_boundaries(ts, season, half, quarter):
    p = time_parts(ts)
    assert (p["season"], p["half_year"], p["quarter"]) == (season, half, quarter)


def test_weekday_weekend():
    assert time_parts(datetime(2010, 12, 3, 9))["day_type"] == "Weekday"   # Friday
    sat = time_parts(datetime(2010, 12, 4, 9))
    sun = time_parts(datetime(2010, 12, 5, 9))
    mon = time_parts(datetime(2010, 12, 6, 9))
    assert (sat["day_name"], sat["day_of_week"], sat["day_type"]) == ("Saturday", 6, "Weekend")
    assert (sun["day_name"], sun["day_of_week"], sun["day_type"]) == ("Sunday", 7, "Weekend")
    assert (mon["day_name"], mon["day_of_week"], mon["day_type"]) == ("Monday", 1, "Weekday")


def test_time_key_and_parts():
    ts = datetime(2010, 12, 1, 8, 26)
    assert time_key(ts) == 2010120108
    p = time_parts(ts)
    assert p["full_date"] == date(2010, 12, 1) and p["hour"] == 8 and p["day_of_month"] == 1
    assert p["month"] == 12 and p["month_name"] == "December" and p["year"] == 2010


def test_full_range_hours():
    rows = time_rows(date(2010, 12, 1), date(2011, 12, 9))
    assert len(rows) == 374 * 24 == 8976
    keys = [r[0] for r in rows]
    assert keys[0] == 2010120100 and keys[-1] == 2011120923
    assert len(set(keys)) == len(keys)
    assert all(len(r) == len(DIM_TIME_COLUMNS) for r in rows)
    with pytest.raises(ValueError):
        list(hours_between(date(2011, 1, 2), date(2011, 1, 1)))


# ------------------------------------------------------------------ source rows
def test_csv_values_stay_text_and_keep_case(tmp_path):
    path = tmp_path / "p.csv"
    path.write_text("product_id,product_name,product_category,supplier_id,supplier_name\n"
                    "85123A,UPPER,Other,SUP01,Northwind Supplies\n"
                    "85123a,lower,Other,SUP01,Northwind Supplies\n"
                    "01234,LEADING ZERO,Other,SUP02,Atlantic Gifts Ltd\n", encoding="utf-8")
    rows = sl.rows_from_frame(sl.read_csv_as_text(path), cfg.PRODUCT_MD_COLUMNS)
    assert [r[0] for r in rows] == ["85123A", "85123a", "01234"]
    assert all(isinstance(v, str) for r in rows for v in r)


def test_customer_id_text(tmp_path):
    path = tmp_path / "c.csv"
    path.write_text(",".join(cfg.CUSTOMER_MD_COLUMNS) + "\n17850,Male,26-35,Clerk,A,0,Single\n", encoding="utf-8")
    rows = sl.rows_from_frame(sl.read_csv_as_text(path), cfg.CUSTOMER_MD_COLUMNS)
    assert rows[0][0] == "17850" and rows[0][5] == "0"


def test_missing_column_rejected():
    with pytest.raises(ValueError):
        sl.rows_from_frame(pd.DataFrame({"product_id": ["1"]}), cfg.PRODUCT_MD_COLUMNS)


def test_stores_and_suppliers_follow_pdf():
    assert sl.store_rows() == [(1, "Online", "Web"), (2, "London Bridge", "London"),
                               (3, "Manchester Arndale", "Manchester"), (4, "Birmingham Bullring", "Birmingham"),
                               (5, "Edinburgh Princes", "Edinburgh")]
    assert [s[0] for s in sl.supplier_rows()] == ["SUP01", "SUP02", "SUP03", "SUP04", "SUP05"]
    assert sl.supplier_rows()[4] == ("SUP05", "EuroPack Partners")


@pytest.mark.parametrize("value, expected", [(2.55, "2.550"), (0.001, "0.001"), (8142.75, "8142.750"),
                                             ("3.39", "3.390"), (1, "1.000")])
def test_price_exact(value, expected):
    assert str(sl.to_price(value)) == expected


def test_price_with_more_than_three_decimals_rejected():
    with pytest.raises(ValueError):
        sl.to_price(1.2345)


def periodic_frame():
    return pd.DataFrame({
        "transaction_id": ["900001", "900001", "900002", "900003"],
        "customer_id": ["12583", "12583", "17850", "12583"],
        "product_id": ["85123A", "85123a", "22728", "85123A"],
        "quantity": [6, 6, 24, 1],
        "unit_price": [2.55, 2.55, 3.75, 0.85],
        "event_time": pd.to_datetime(["2010-12-01 08:45", "2010-12-01 08:45", "2010-12-01 09:00", "2010-12-01 10:00"]),
        "sales_mode": ["Periodic"] * 4,
        "release_hour": [0, 0, 0, 1],
        "released": [0] * 4,
    })


def test_periodic_rows_keep_order_ids_case_and_groups():
    rows = sl.periodic_rows(periodic_frame())
    assert [r[0] for r in rows] == [1, 2, 3, 4]                      # staging_id follows source order
    assert [r[3] for r in rows] == ["85123A", "85123a", "22728", "85123A"]
    assert [r[8] for r in rows] == [0, 0, 0, 1]                      # release_hour copied
    assert all(r[9] == 0 and r[7] == "Periodic" for r in rows)       # not yet released
    assert rows[0][5] == Decimal("2.550") and isinstance(rows[0][6], datetime)
    assert isinstance(rows[0][4], int) and isinstance(rows[0][8], int)


def test_periodic_rows_reject_bad_input():
    bad_order = periodic_frame()
    bad_order.loc[3, "release_hour"] = 0
    bad_order.loc[0, "release_hour"] = 1
    with pytest.raises(ValueError):
        sl.periodic_rows(bad_order)
    online = periodic_frame()
    online.loc[2, "sales_mode"] = "Online"
    with pytest.raises(ValueError):
        sl.periodic_rows(online)


# ------------------------------------------------------------------ comparison and rerun logic
def test_canon_matches_mysql_types():
    src = [(1, "85123A", Decimal("2.550"), datetime(2010, 12, 1, 8, 45), date(2010, 12, 1), 0)]
    from_db = [(1, bytearray(b"85123A"), Decimal("2.55"), datetime(2010, 12, 1, 8, 45), date(2010, 12, 1), 0)]
    assert sl.canon_rows(src) == sl.canon_rows(from_db)
    assert sl.canon_rows([("85123A",)]) != sl.canon_rows([("85123a",)])


def test_canon_rows_counts_duplicates():
    assert sl.canon_rows([("a",), ("a",)]) != sl.canon_rows([("a",)])


def test_decide_action():
    assert sl.decide_action(0, False) == "insert"
    assert sl.decide_action(10, True) == "skip"
    assert sl.decide_action(10, False) == "stop"


def test_load_table_never_writes_when_rows_differ_or_match(monkeypatch):
    inserted = []
    monkeypatch.setattr(sl, "insert_all", lambda conn, t, c, rows: inserted.append(len(rows)))
    monkeypatch.setattr(sl.db, "fetch_one", lambda *a, **k: (0,))
    rows = [("1", "x"), ("2", "y")]

    monkeypatch.setattr(sl, "count_rows", lambda conn, t: 2)
    monkeypatch.setattr(sl, "db_rows", lambda conn, t, c: [("1", "x"), ("2", "y")])
    assert sl.load_table(None, "t", ["a", "b"], rows) == "skip"
    monkeypatch.setattr(sl, "db_rows", lambda conn, t, c: [("1", "x"), ("2", "CHANGED")])
    assert sl.load_table(None, "t", ["a", "b"], rows) == "stop"
    monkeypatch.setattr(sl, "count_rows", lambda conn, t: 1)
    assert sl.load_table(None, "t", ["a", "b"], rows) == "stop"
    assert inserted == []

    monkeypatch.setattr(sl, "count_rows", lambda conn, t: 0)
    assert sl.load_table(None, "t", ["a", "b"], rows) == "insert"
    assert inserted == [2]


def test_verify_before_load_reports_empty_tables_without_crashing(monkeypatch, capsys):
    class FakeConn:
        def close(self):
            pass
    monkeypatch.setattr(sl, "build_sources", lambda e, d: ({t: [("x",)] for t, _ in sl.TABLE_SPECS}, {}))
    monkeypatch.setattr(sl, "online_hours_and_ids", lambda d: (pd.DataFrame(), set()))
    monkeypatch.setattr(sl.db, "connect", lambda s: FakeConn())
    monkeypatch.setattr(sl, "count_rows", lambda conn, t: 0)
    assert sl.run_verify({}, "x.xlsx", "Data") is False
    out = capsys.readouterr().out
    assert "staging_loader.py load" in out and "NOT RUN" in out


# ------------------------------------------------------------------ real data (no database)
@pytest.mark.skipif(not os.path.exists(EXCEL), reason="raw Excel file not present")
def test_real_sources_match_phase3():
    sources, prep = sl.build_sources(EXCEL, os.path.join(PROJECT, "Data"))
    periodic = sources["periodic_sales_data"]
    assert len(sources["customer_master_data"]) == prep["customers"] == 4338
    assert len(sources["product_master_data"]) == prep["products"] == 3665
    assert len(periodic) == prep["periodic_sales_records"] == 119144
    assert len(sources["Dim_Time"]) == 8976
    assert [r[0] for r in periodic] == list(range(1, len(periodic) + 1))
    groups = {}
    for r in periodic:
        groups.setdefault(r[1], set()).add(r[8])
    assert all(len(g) == 1 for g in groups.values())                 # no invoice in two groups
    assert len(groups) == prep["periodic_carts"]
    time_keys = {r[0] for r in sources["Dim_Time"]}
    assert {time_key(r[6]) for r in periodic} <= time_keys
    online = pd.read_csv(os.path.join(PROJECT, "Data", "online_sales_stream.csv"), dtype=str, keep_default_na=False)
    assert set(online["transaction_id"]).isdisjoint(groups)
    assert len(online) + len(periodic) == prep["cleaned_sales_records"]
