"""Tests for data_cleaning.py. Run from the project folder:  python -m pytest tests/test_cleaning.py -v"""

import os
import sys

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
from data_cleaning import clean_transactions, normalise_customer_id, clean_text  # noqa: E402

RAW_FILE = os.path.join(os.path.dirname(__file__), "..", "Data", "raw", "Online Retail.xlsx")


def make_rows():
    """Small controlled dataset: each row tests one rule."""
    rows = [
        # id, product, name, qty, time, price, customer, country, expected_kept
        ("536365", "85123A", "WHITE HEART", 6, "2010-12-01 08:26", 2.55, "17850", "United Kingdom", True),
        ("536366", "85123a", "  heart  ", 2, "2010-12-01 09:00", 1.00, "17850", "France", True),   # lower-case code kept
        ("536367", "22000", "NEG QTY", -1, "2010-12-01 09:10", 1.00, "12345", "UK", False),        # qty <= 0
        ("536368", "22001", "ZERO QTY", 0, "2010-12-01 09:10", 1.00, "12345", "UK", False),        # qty = 0
        ("536369", "22002", "ZERO PRICE", 5, "2010-12-01 09:10", 0.0, "12345", "UK", False),       # price = 0
        ("A563185", "B", "Adjust bad debt", 1, "2011-08-12 14:50", -11062.06, "12345", "UK", False),  # price < 0
        ("536370", "22003", "NO CUSTOMER", 5, "2010-12-01 09:10", 1.0, None, "UK", False),         # missing customer
        ("C536371", "22004", "CANCELLED", 5, "2010-12-01 09:10", 1.0, "12345", "UK", False),       # cancellation (positive qty on purpose)
        ("536372", "22005", None, 3, "2010-12-01 09:10", 1.0, "12345", "UK", True),                # missing description is allowed
    ]
    df = pd.DataFrame(rows, columns=["transaction_id", "product_id", "product_name", "quantity",
                                     "event_time", "unit_price", "customer_id", "country", "keep"])
    df["event_time"] = pd.to_datetime(df["event_time"])
    return df


def test_rules_keep_only_valid_rows():
    df = make_rows()
    clean, stats = clean_transactions(df.drop(columns="keep"))
    assert list(clean["transaction_id"]) == list(df[df["keep"]]["transaction_id"])
    assert stats["before_cleaning"] == 9
    assert stats["after_cleaning"] == 3
    assert stats["removed_total"] == 6


def test_each_rule_counted():
    clean, stats = clean_transactions(make_rows().drop(columns="keep"))
    assert stats["removed_quantity_not_positive"] == 2
    assert stats["removed_unit_price_not_positive"] == 2
    assert stats["removed_missing_customer_id"] == 1
    assert stats["removed_cancellation_invoice"] == 1


def test_no_cancellations_or_invalid_values_left():
    clean, _ = clean_transactions(make_rows().drop(columns="keep"))
    assert not clean["transaction_id"].str.upper().str.startswith("C").any()
    assert (clean["quantity"] > 0).all()
    assert (clean["unit_price"] > 0).all()
    assert clean["customer_id"].notna().all()


def test_case_sensitive_product_codes_are_not_merged():
    clean, _ = clean_transactions(make_rows().drop(columns="keep"))
    assert {"85123A", "85123a"} <= set(clean["product_id"])


def test_customer_id_normalisation():
    assert normalise_customer_id(17850.0) == "17850"
    assert normalise_customer_id("12346.0") == "12346"
    assert normalise_customer_id(float("nan")) is None
    assert normalise_customer_id(None) is None
    with pytest.raises(ValueError):
        normalise_customer_id(123.5)


def test_clean_text():
    assert clean_text("  heart  ") == "heart"
    assert clean_text("   ") is None
    assert clean_text(None) is None


@pytest.mark.skipif(not os.path.exists(RAW_FILE), reason="real dataset not present")
def test_real_file():
    """Full dataset check: types and rules hold on the real file."""
    from data_cleaning import load_raw
    raw = load_raw(RAW_FILE)
    clean, stats = clean_transactions(raw)
    assert stats["before_cleaning"] == len(raw) == 541909
    assert stats["after_cleaning"] == len(clean)
    assert stats["before_cleaning"] - stats["after_cleaning"] == stats["removed_total"]
    assert (clean["quantity"] > 0).all() and (clean["unit_price"] > 0).all()
    assert clean["customer_id"].notna().all()
    assert not clean["transaction_id"].str.startswith("C").any()
    assert not clean["customer_id"].str.contains(r"\.").any()          # no '17850.0'
    assert clean["product_id"].map(type).eq(str).all()                 # codes kept as text
    assert clean["event_time"].min() >= pd.Timestamp("2010-12-01")
    assert clean["event_time"].max() <= pd.Timestamp("2011-12-10")
