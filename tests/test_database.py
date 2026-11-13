"""Tests for database.py helpers that do not need a MySQL server.
Run from the project folder:  py -m pytest tests/test_database.py -v"""

import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import database as db  # noqa: E402

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "Create-DW", "create_dw.sql")


def load_statements():
    with open(SCRIPT, encoding="utf-8") as f:
        return db.split_sql_script(f.read())


def test_script_statement_order():
    stmts = [" ".join(s.split()) for s in load_statements()]
    kinds = [s.split("(")[0].strip() for s in stmts]
    # database first, then the view, then drops (fact before dimensions), then creates
    assert kinds[0].startswith("CREATE DATABASE IF NOT EXISTS retail_dw")
    assert kinds[1] == "USE retail_dw"
    assert kinds[2] == "DROP VIEW IF EXISTS STORE_QUARTERLY_SALES"
    drops = [k for k in kinds if k.startswith("DROP TABLE")]
    assert drops[0] == "DROP TABLE IF EXISTS Fact_Sales"
    creates = [k.split()[2] for k in kinds if k.startswith("CREATE TABLE")]
    assert creates.index("Fact_Sales") > max(creates.index(d) for d in
                                             ["Dim_Customer", "Dim_Product", "Dim_Supplier", "Dim_Store", "Dim_Time"])
    # every table that is created is also dropped first
    dropped = {k.split()[-1] for k in drops}
    assert set(creates) == dropped
    assert len(creates) == 11                 # 6 star + 4 working tables + the Section 16 Live_Cache
    assert drops.index("DROP TABLE IF EXISTS Live_Cache") < min(
        drops.index(f"DROP TABLE IF EXISTS {d}") for d in ["Dim_Customer", "Dim_Product", "Dim_Supplier", "Dim_Store", "Dim_Time"])


def test_every_statement_is_complete():
    for s in load_statements():
        assert s.count("(") == s.count(")"), s[:60]
        assert ";" not in s, s[:60]          # nothing merged into one statement


def test_expected_columns_match_script():
    """The column lists that `verify` checks must be exactly the columns created by the script."""
    for s in load_statements():
        m = re.match(r"CREATE TABLE (\w+) \((.*)\) ENGINE", " ".join(s.split()))
        if not m:
            continue
        table, body = m.group(1).lower(), m.group(2)
        cols = [part.strip().split()[0] for part in re.split(r",(?![^(]*\))", body)
                if not part.strip().upper().startswith("CONSTRAINT")]
        cols = [c for c in cols if not c.startswith("--")]
        assert cols == db.EXPECTED_COLUMNS[table], table


def test_business_keys_are_case_sensitive_in_script():
    for s in load_statements():
        for col in ["customer_id", "product_id", "transaction_id", "supplier_id", "source_record_id"]:
            for line in s.splitlines():
                if line.strip().startswith(col + " ") and "VARCHAR" in line:
                    assert "COLLATE utf8mb4_bin" in line, line


def test_split_ignores_comment_lines():
    text = "-- a; comment\nSELECT 1;\n\n-- x\nSELECT\n  2;\n"
    assert db.split_sql_script(text) == ["SELECT 1", "SELECT\n  2"]
