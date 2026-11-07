"""Tests for master_data.py. Run from the project folder:  python -m pytest tests/test_master_data.py -v"""

import hashlib
import os
import sys

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import config as cfg  # noqa: E402
import master_data as md  # noqa: E402

RAW_FILE = os.path.join(os.path.dirname(__file__), "..", "Data", "raw", "Online Retail.xlsx")


def manual_stable(text, n):
    """Re-implementation written step by step, exactly as in the PDF."""
    hex8 = hashlib.md5(text.encode("utf-8")).hexdigest()[:8]
    return int(hex8, 16) % n


def small_df():
    rows = [
        ("536365", "85123A", "WHITE HEART", 6, "2010-12-01 08:26", 2.55, "17850", "United Kingdom"),
        ("536365", "71053", "LANTERN", 6, "2010-12-01 08:26", 3.39, "17850", "United Kingdom"),
        ("536366", "85123A", "WHITE HANGING HEART", 2, "2010-12-01 09:00", 2.55, "17850", "France"),
        ("536367", "85123a", None, 1, "2010-12-01 07:00", 1.00, "12346", "France"),
        ("536368", "22000", "ABC", 1, "2010-12-02 07:00", 1.00, "12346", "Germany"),
        ("536368", "22000", "ABD", 1, "2010-12-02 07:00", 1.00, "12346", "Germany"),
    ]
    df = pd.DataFrame(rows, columns=["transaction_id", "product_id", "product_name", "quantity",
                                     "event_time", "unit_price", "customer_id", "country"])
    df["event_time"] = pd.to_datetime(df["event_time"])
    return df


def test_stable_matches_pdf_definition():
    for text in ["536365", "17850age", "85123Acat", "C536379", "£ü"]:
        for n in [2, 3, 4, 5, 7, 10]:
            assert md.stable(text, n) == manual_stable(text, n)


def test_sales_mode_rule():
    for inv in ["536365", "536366", "540000", "581587"]:
        r = manual_stable(inv, 10)
        assert md.sales_mode_for(inv) == ("Online" if r <= 6 else "Periodic")


def test_store_rule():
    for inv in ["536365", "536366", "540000", "581587"]:
        assert md.store_id_for(inv, "Online") == 1
        assert md.store_id_for(inv, "Periodic") == 2 + manual_stable(inv, 4)
        assert md.store_id_for(inv, "Periodic") in (2, 3, 4, 5)


def test_whole_cart_gets_same_mode_and_store():
    prepared = md.add_sales_mode_and_store(small_df())
    per_cart = prepared.groupby("transaction_id")[["sales_mode", "store_id"]].nunique()
    assert (per_cart == 1).all().all()


def test_customer_attributes_follow_lists():
    a = md.customer_attributes("17850", "United Kingdom")
    assert a["gender"] == cfg.GENDERS[manual_stable("17850", 2)]
    assert a["age_group"] == cfg.AGE_GROUPS[manual_stable("17850age", 7)]
    assert a["occupation"] == cfg.OCCUPATIONS[manual_stable("17850occ", 10)]
    assert a["city_category"] == cfg.CITY_CATEGORIES[manual_stable("17850United Kingdom", 3)]
    assert a["stay_in_current_city_years"] == cfg.STAY_YEARS[manual_stable("17850stay", 5)]
    assert a["marital_status"] == cfg.MARITAL_STATUSES[manual_stable("17850mar", 2)]
    assert md.customer_attributes("17850", "United Kingdom") == a   # deterministic


def test_first_country_used():
    customers = md.build_customer_master_data(small_df()).set_index("customer_id")
    # 17850 first bought in UK; 12346 first bought (earliest time 07:00 on 1 Dec) in France
    assert customers.loc["17850", "city_category"] == cfg.CITY_CATEGORIES[manual_stable("17850United Kingdom", 3)]
    assert customers.loc["12346", "city_category"] == cfg.CITY_CATEGORIES[manual_stable("12346France", 3)]
    assert len(customers) == 2


def test_product_names_and_attributes():
    products = md.build_product_master_data(small_df()).set_index("product_id")
    assert products.loc["85123A", "product_name"] == "WHITE HANGING HEART"   # longest
    assert products.loc["85123a", "product_name"] == "UNKNOWN"               # no description
    assert products.loc["22000", "product_name"] == "ABC"                    # tie -> alphabetical
    assert len(products) == 4                                                # case kept separate
    sid, sname = cfg.SUPPLIERS[manual_stable("71053", 5)]
    assert products.loc["71053", "supplier_id"] == sid and products.loc["71053", "supplier_name"] == sname
    assert products.loc["71053", "product_category"] == cfg.PRODUCT_CATEGORIES[manual_stable("71053cat", 10)]


def periodic_carts_df(cart_sizes):
    """Periodic carts with the given numbers of rows, one cart per minute (in reverse file order)."""
    rows = []
    for i, size in enumerate(cart_sizes):
        t = pd.Timestamp("2011-01-01") + pd.Timedelta(minutes=i)
        for line in range(size):
            rows.append((f"5{i:05d}", "1", f"P{line}", 1, 1.0, t, "Periodic"))
    df = pd.DataFrame(rows, columns=cfg.ONLINE_FILE_COLUMNS)
    return df.iloc[::-1].reset_index(drop=True)          # unsorted input on purpose


def check_groups(groups_df, n_records, n_groups=48):
    sizes = groups_df.groupby("release_hour").size()
    assert sorted(sizes.index) == list(range(n_groups))                     # all groups non-empty
    assert sizes.sum() == n_records == len(groups_df)                        # every record exactly once
    assert (groups_df.groupby("transaction_id")["release_hour"].nunique() == 1).all()   # no cart split
    cart_time = groups_df.groupby("transaction_id").agg(t=("event_time", "min"), g=("release_hour", "first"))
    assert cart_time.sort_values("t")["g"].is_monotonic_increasing         # later carts never in earlier groups
    assert (groups_df["released"] == 0).all()
    return sizes


def test_periodic_groups_single_row_carts():
    df = periodic_carts_df([1] * 100)
    groups = md.build_periodic_groups(df, groups=48)
    sizes = check_groups(groups, 100)
    assert sizes.max() - sizes.min() <= 1
    assert groups["event_time"].is_monotonic_increasing


def test_periodic_groups_never_split_a_cart():
    # 960 rows; ideal group size 20; carts of up to 19 rows cross the ideal cut points
    # (every cart is smaller than a group, as in the real data: largest periodic cart 542 << ~2,480)
    pattern = [7, 13, 19, 3, 5, 12, 11]               # 70 rows per pattern
    cart_sizes = pattern * 13 + [10] * 5              # 13*70 + 50 = 960 rows
    df = periodic_carts_df(cart_sizes)
    groups = md.build_periodic_groups(df, groups=48)
    sizes = check_groups(groups, 960)
    assert sizes.max() < 20 + 19 and sizes.min() > 20 - 19   # a cut moves by less than one cart
    # rows of a cart stay next to each other
    tids = list(groups["transaction_id"])
    seen = set()
    for i, t in enumerate(tids):
        if t in seen and tids[i - 1] != t:
            raise AssertionError(f"cart {t} is not contiguous")
        seen.add(t)


def test_periodic_groups_error_if_a_cart_is_too_big():
    df = periodic_carts_df([200] + [1] * 10)          # one cart larger than all groups together
    with pytest.raises(ValueError):
        md.build_periodic_groups(df, groups=48)


def test_case_sensitive_product_ids_stay_separate():
    df = small_df()
    df.loc[len(df)] = ["536399", "85123a", "LOWER CASE ITEM", 1, pd.Timestamp("2010-12-03"), 1.0, "12346", "France"]
    products = md.build_product_master_data(df).set_index("product_id")
    assert "85123A" in products.index and "85123a" in products.index
    assert products.loc["85123a", "product_name"] == "LOWER CASE ITEM"
    assert products.loc["85123A", "product_name"] == "WHITE HANGING HEART"
    # attributes come from the exact id text, so the two codes are hashed separately
    assert products.loc["85123a", "supplier_id"] == cfg.SUPPLIERS[manual_stable("85123a", 5)][0]
    assert products.loc["85123A", "supplier_id"] == cfg.SUPPLIERS[manual_stable("85123A", 5)][0]


def test_online_file_columns():
    prepared = md.add_sales_mode_and_store(small_df())
    online = md.build_online_stream(prepared)
    assert list(online.columns) == cfg.ONLINE_FILE_COLUMNS
    assert (online["sales_mode"] == "Online").all()


@pytest.mark.skipif(not os.path.exists(RAW_FILE), reason="real dataset not present")
def test_real_file():
    from data_cleaning import load_raw, clean_transactions
    clean, _ = clean_transactions(load_raw(RAW_FILE))
    r = md.prepare_all(clean)
    s = r["stats"]
    assert s["online_sales_records"] + s["periodic_sales_records"] == len(clean)
    assert s["online_carts"] + s["periodic_carts"] == s["cleaned_carts"] == clean["transaction_id"].nunique()
    assert 65 <= s["online_carts_percent"] <= 75
    assert s["customers"] == clean["customer_id"].nunique()
    assert s["products"] == clean["product_id"].nunique()
    assert r["customers"]["customer_id"].is_unique and r["products"]["product_id"].is_unique
    raw_codes = set(load_raw(RAW_FILE)["product_id"].dropna())
    assert set(r["products"]["product_id"]) <= raw_codes          # ids kept exactly as in the file
    check_groups(r["periodic"], s["periodic_sales_records"])
    assert s["periodic_carts_split_across_groups"] == 0
    per_cart = r["prepared"].groupby("transaction_id")[["sales_mode", "store_id"]].nunique()
    assert (per_cart == 1).all().all()
    assert set(r["prepared"].loc[r["prepared"].sales_mode == "Online", "store_id"]) == {1}
    assert set(r["prepared"].loc[r["prepared"].sales_mode == "Periodic", "store_id"]) <= {2, 3, 4, 5}
