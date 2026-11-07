"""Offline checks of the Phase 10 test material: fixture design, reference results, comparator, SQL script structure."""
import os
import re
import sys
from copy import deepcopy
from decimal import Decimal

import pytest

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import query_reference as qr  # noqa: E402
import database as db  # noqa: E402

SQL = os.path.join(os.path.dirname(__file__), "..", "Queries-DW", "olap_queries.sql")
R = qr.reference(qr.FIXTURE)


def test_fixture_known_answers_hold_in_reference():
    failed = [msg for ok, msg in qr.known_answer_checks(R, len(qr.FIXTURE)) if not ok]
    assert failed == []


def test_fixture_is_valid_star_data():
    ids = [f["source_record_id"] for f in qr.FIXTURE]
    assert len(ids) == len(set(ids))
    assert all(f["revenue"] > 0 and f["quantity"] > 0 for f in qr.FIXTURE)
    assert all(f["event_time"].date().isoformat() <= "2011-12-09" for f in qr.FIXTURE)
    dec2010 = [f for f in qr.FIXTURE if f["event_time"].year == 2010]
    assert dec2010 and all(f["event_time"].day <= 23 for f in dec2010)


def test_comparator_accepts_equal_and_rejects_changes():
    for name in R:
        assert qr.compare(name, R[name], R[name]) == [], name
    changed = deepcopy(R)
    row = list(changed["Q9"][0])
    row[4] = row[4] + Decimal("1")
    changed["Q9"][0] = tuple(row)
    assert qr.compare("Q9", changed["Q9"], R["Q9"])
    assert qr.compare("Q20", list(reversed(R["Q20"])), R["Q20"])           # order matters for Q20
    assert qr.compare("Q16", R["Q16"][:4], R["Q16"])
    nulled = [tuple(None if i == 6 else v for i, v in enumerate(r)) for r in R["Q12"]]
    assert qr.compare("Q12", nulled, R["Q12"])                              # NULL vs value is a difference


def statements():
    with open(SQL, encoding="utf-8") as f:
        return [s for s in db.split_sql_script(f.read()) if not s.lower().startswith("use ")]


def test_sql_script_structure():
    s = statements()
    assert len(s) == 22                                                      # Q1-Q19 + Q20 (drop, create, select)
    joined = "\n".join(s)
    assert "revenue" in joined and "unit_price" not in joined               # stored revenue only
    assert not re.search(r"quantity\s*\*", joined)
    view = s[20]
    assert view.startswith("create view STORE_QUARTERLY_SALES") and "order by" not in view
    assert s[21].rstrip().endswith("order by store_name, year, quarter")
    assert "with rollup" in s[16] and "grouping(p.product_id)" in s[16] and "group by t.year, s.store_name, sp.supplier_name, p.product_id" in s[16]
    assert "select distinct transaction_id, product_key" in s[15] and "a.product_key < b.product_key" in s[15]
    for i in (8, 11, 14):                                                    # Q9, Q12, Q15 adjacency guard
        assert re.search(r"previous_(month|quarter)_index = year \* (12|4) \+ (month|quarter) - 1", s[i])
    assert "t.year" not in s[9]                                              # Q10: no year grouping
    assert "product_share" not in s[12]                                      # Q13: extra percentage removed
    for i in (0, 10):
        assert "order by sum(f.revenue) desc, p.product_id" in s[i]          # Q1, Q11 tie-break
    assert "row_number() over (partition by p.product_category" in s[4]      # Q5 exactly five


def test_sql_keywords_lowercase_and_exact_names():
    text = open(SQL, encoding="utf-8").read()
    code = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    for kw in ("SELECT", "FROM", "JOIN", "WHERE", "GROUP BY", "ORDER BY", "WITH ", "PARTITION BY", "CREATE VIEW"):
        assert kw not in code, kw
    for table in ("Fact_Sales", "Dim_Customer", "Dim_Product", "Dim_Supplier", "Dim_Store", "Dim_Time"):
        assert table in code
    assert not re.search(r"\bfact_sales\b|\bdim_time\b", code)


# ------------------------------------------------------------------ R2: exact vs tolerant comparison
def _with(rows, row_i, col_i, delta=None, value="unset"):
    rows = [list(r) for r in rows]
    rows[row_i][col_i] = (Decimal(str(rows[row_i][col_i])) + delta) if value == "unset" else value
    return [tuple(r) for r in rows]


def test_money_sums_and_counts_compare_exactly():
    assert qr.compare("Q1", _with(R["Q1"], 0, 8, Decimal("0.001")), R["Q1"])     # monthly revenue off by 0.001
    assert qr.compare("Q20", _with(R["Q20"], 0, 4, Decimal("0.005")), R["Q20"])  # quarterly sum off by 0.005
    i = next(i for i, r in enumerate(R["Q7"]))
    assert qr.compare("Q7", _with(R["Q7"], i, 3, Decimal("1")), R["Q7"])         # transaction count
    assert qr.compare("Q16", _with(R["Q16"], 0, 4, Decimal("1")), R["Q16"])      # carts_together
    assert qr.compare("Q18", _with(R["Q18"], 0, 3, Decimal("1")), R["Q18"])      # h1_quantity
    assert qr.values_equal(Decimal("15.300"), Decimal("15.3"))                  # same value, other scale
    assert not qr.values_equal(Decimal("0"), None) and qr.values_equal(None, None)


def test_tolerance_only_on_rounded_or_calculated_columns():
    g = next(i for i, r in enumerate(R["Q9"]) if r[6] is not None)
    assert qr.compare("Q9", _with(R["Q9"], g, 6, Decimal("0.005")), R["Q9"]) == []   # growth % within 0.01
    assert qr.compare("Q9", _with(R["Q9"], g, 6, Decimal("0.02")), R["Q9"])          # beyond tolerance
    assert qr.compare("Q9", _with(R["Q9"], g, 4, Decimal("0.001")), R["Q9"])         # monthly_sales exact
    assert qr.compare("Q9", _with(R["Q9"], g, 6, value=None), R["Q9"])               # value vs NULL
    s = next(i for i, r in enumerate(R["Q19"]) if r[0] == "SP1")
    assert qr.compare("Q19", _with(R["Q19"], s, 4, Decimal("0.0005")), R["Q19"]) == []
    assert qr.compare("Q19", _with(R["Q19"], s, 4, Decimal("0.002")), R["Q19"])
    assert qr.compare("Q19", _with(R["Q19"], s, 3, Decimal("0.001")), R["Q19"])      # daily revenue exact
    assert set(qr.APPROX_COLUMNS) == {"Q7", "Q9", "Q10", "Q12", "Q13", "Q15", "Q19"}


# ------------------------------------------------------------------ R3: statement allow-list and database guard
def test_actual_script_passes_allow_list():
    kinds = qr.check_script_statements(statements())
    assert kinds.count("query") == 20 and kinds.count("drop view") == 1 and kinds.count("create view") == 1


@pytest.mark.parametrize("bad", [
    "drop view if exists OTHER_VIEW",
    "drop table Fact_Sales",
    "drop database retail_dw",
    "truncate table Fact_Sales",
    "insert into Fact_Sales (sales_key) values (1)",
    "update Fact_Sales set revenue = 0",
    "delete from Dim_Time",
    "create table x (a int)",
    "create view OTHER as select 1",
    "alter table Fact_Sales add column x int",
    "select * from Fact_Sales into outfile 'x.csv'",
    "with a as (select 1) select * from a for update",
    "use retail_dw",
    "set global read_only = 0",
])
def test_allow_list_rejects_changes(bad):
    good = statements()
    with pytest.raises(ValueError):
        qr.check_script_statements(good[:19] + [bad] + good[19:])


def test_allow_list_requires_exactly_one_view_drop_and_create():
    good = statements()
    with pytest.raises(ValueError):
        qr.check_script_statements(good + [good[19]])                       # second drop view
    with pytest.raises(ValueError):
        qr.check_script_statements(good[:20] + good[21:])                   # create view missing


class _Conn:
    def __init__(self, name):
        self.name, self.log = name, []

    def cursor(self):
        conn = self

        class C:
            def execute(self, sql, params=()):
                conn.log.append(sql)

            def fetchone(self):
                return (conn.name,)

            def fetchall(self):
                return [(7,)]

            def close(self):
                pass
        return C()

    def rollback(self):
        self.log.append("ROLLBACK")


def test_scratch_database_guard():
    assert qr.assert_scratch_database(_Conn("retail_dw_query_test"), "retail_dw_query_test") == "retail_dw_query_test"
    assert qr.assert_scratch_database(_Conn(bytearray(b"retail_dw_query_test")), "retail_dw_query_test")
    for actual, expected in (("retail_dw", "retail_dw_query_test"), ("retail_dw", "retail_dw"),
                             ("other_test", "retail_dw_query_test"), (None, "retail_dw_query_test")):
        with pytest.raises(SystemExit):
            qr.assert_scratch_database(_Conn(actual), expected)


# ------------------------------------------------------------------ R1: fresh snapshot before production counts
def test_fresh_counts_ends_the_read_transaction_first():
    import integration_dw_real as idr
    conn = _Conn("retail_dw")
    idr.fresh_counts(conn)
    assert conn.log[0] == "ROLLBACK" and all(s.startswith("SELECT COUNT(*)") for s in conn.log[1:])
    assert len(conn.log) == 1 + len(idr.ALL_TABLES)


def test_every_production_unchanged_check_uses_a_fresh_snapshot():
    here = os.path.dirname(__file__)
    for name in ("integration_dw_real.py", "integration_phase9_real.py", "run_queries_known_answers.py",
                 "run_queries_test_db.py"):
        text = open(os.path.join(here, name), encoding="utf-8").read()
        assert not re.search(r"(?<!fresh_)counts\((real|real_conn)\)", text), name
        assert "fresh_counts(" in text, name
    mj = open(os.path.join(here, "integration_meshjoin_real.py"), encoding="utf-8").read()
    assert mj.count("conn.rollback()                      # fresh snapshot") == 2
