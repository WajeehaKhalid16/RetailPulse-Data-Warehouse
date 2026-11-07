"""
master_data.py
Data preparation after cleaning (assignment Sections 5.2 - 5.4):
  * sales_mode per shopping cart (MD5 rule)
  * store per shopping cart (MD5 rule)
  * Customer Master Data and Product Master Data (MD5 'stable' rule)
  * online_sales_stream.csv
  * periodic transactions sorted by event_time and divided into 48 groups

No random numbers are used anywhere. The same id always gets the same values.
"""

import hashlib
import json
import os
import sys

import numpy as np
import pandas as pd

import config as cfg


# ------------------------------------------------------------------ MD5 rules
def stable(text, n):
    """stable(text, n) = int(first 8 hex chars of MD5(text as UTF-8), 16) % n  (Section 5.4.3)."""
    digest = hashlib.md5(str(text).encode("utf-8")).hexdigest()
    return int(digest[:8], 16) % n


def sales_mode_for(transaction_id):
    """Remainder 0-6 -> Online, 7-9 -> Periodic. Applied to the invoice, not to each product."""
    return cfg.ONLINE if stable(transaction_id, 10) in cfg.ONLINE_REMAINDERS else cfg.PERIODIC


def store_id_for(transaction_id, sales_mode):
    """Online carts -> store 1; store carts -> 2 + (MD5 number % 4)."""
    if sales_mode == cfg.ONLINE:
        return 1
    return 2 + stable(transaction_id, 4)


def customer_attributes(customer_id, country):
    """Returns the six customer attributes for one customer (Section 5.4.3)."""
    cid = str(customer_id)
    return {
        "customer_id": cid,
        "gender": cfg.GENDERS[stable(cid, 2)],
        "age_group": cfg.AGE_GROUPS[stable(cid + "age", 7)],
        "occupation": cfg.OCCUPATIONS[stable(cid + "occ", 10)],
        "city_category": cfg.CITY_CATEGORIES[stable(cid + str(country), 3)],
        "stay_in_current_city_years": cfg.STAY_YEARS[stable(cid + "stay", 5)],
        "marital_status": cfg.MARITAL_STATUSES[stable(cid + "mar", 2)],
    }


def product_attributes(product_id, product_name):
    """Returns the product attributes for one product (Section 5.4.3)."""
    pid = str(product_id)
    supplier_id, supplier_name = cfg.SUPPLIERS[stable(pid, 5)]
    return {
        "product_id": pid,
        "product_name": product_name if product_name else cfg.UNKNOWN_PRODUCT_NAME,
        "product_category": cfg.PRODUCT_CATEGORIES[stable(pid + "cat", 10)],
        "supplier_id": supplier_id,
        "supplier_name": supplier_name,
    }


# ------------------------------------------------------------------ helpers
def add_sales_mode_and_store(clean_df):
    """Adds sales_mode and store_id. Computed once per invoice, so a whole cart shares them."""
    df = clean_df.copy()
    invoices = pd.Series(df["transaction_id"].unique())
    mode_by_invoice = dict(zip(invoices, invoices.map(sales_mode_for)))
    df["sales_mode"] = df["transaction_id"].map(mode_by_invoice)
    store_by_invoice = {inv: store_id_for(inv, mode) for inv, mode in mode_by_invoice.items()}
    df["store_id"] = df["transaction_id"].map(store_by_invoice)
    return df


def sort_by_event_time(df):
    """Sort by event_time; ties keep the original file order (stable sort)."""
    df = df.copy()
    df["_file_order"] = np.arange(len(df))
    df = df.sort_values(["event_time", "_file_order"], kind="mergesort")
    return df.drop(columns="_file_order").reset_index(drop=True)


def first_country_per_customer(clean_df):
    """Country on each customer's FIRST cleaned transaction (earliest event_time, then file order)."""
    ordered = sort_by_event_time(clean_df[["customer_id", "event_time", "country"]])
    return ordered.drop_duplicates("customer_id", keep="first").set_index("customer_id")["country"]


def longest_description_per_product(clean_df):
    """Longest non-empty description per product; ties -> alphabetically first; none -> UNKNOWN."""
    names = {}
    for pid, desc in zip(clean_df["product_id"], clean_df["product_name"]):
        if desc is None or (isinstance(desc, float) and pd.isna(desc)) or str(desc).strip() == "":
            names.setdefault(pid, None)
            continue
        desc = str(desc).strip()
        best = names.get(pid)
        if best is None or len(desc) > len(best) or (len(desc) == len(best) and desc < best):
            names[pid] = desc
    return names


# ------------------------------------------------------------------ builders
def build_customer_master_data(clean_df):
    countries = first_country_per_customer(clean_df)
    rows = [customer_attributes(cid, countries[cid]) for cid in sorted(countries.index, key=int)]
    return pd.DataFrame(rows, columns=cfg.CUSTOMER_MD_COLUMNS)


def build_product_master_data(clean_df):
    names = longest_description_per_product(clean_df)
    rows = [product_attributes(pid, names[pid]) for pid in sorted(names)]
    return pd.DataFrame(rows, columns=cfg.PRODUCT_MD_COLUMNS)


def build_online_stream(prepared_df):
    """Online transactions in event_time order, exactly the 7 required columns."""
    online = sort_by_event_time(prepared_df[prepared_df["sales_mode"] == cfg.ONLINE])
    return online[cfg.ONLINE_FILE_COLUMNS].reset_index(drop=True)


def build_periodic_groups(prepared_df, groups=cfg.PERIODIC_GROUPS):
    """
    Periodic sales records sorted by event_time and divided into `groups` groups of
    approximately equal size WITHOUT splitting a shopping cart (decision A-10).

    1. Rows are sorted by event_time (ties: file order).
    2. Carts are ordered by their first row in that sorted list; a cart's rows stay together.
    3. The ideal cut points are at k * n / groups rows. A cart is placed in the group in which
       its FIRST row falls, so a cut that would land inside a cart moves to the end of that cart.
    release_hour = group number (0..47); released = 0 (not yet extracted).
    """
    periodic = sort_by_event_time(prepared_df[prepared_df["sales_mode"] == cfg.PERIODIC])
    periodic["_row_pos"] = np.arange(len(periodic))
    first_pos = periodic.groupby("transaction_id")["_row_pos"].transform("min")
    periodic["_cart_pos"] = first_pos
    periodic = periodic.sort_values(["_cart_pos", "_row_pos"], kind="mergesort").reset_index(drop=True)

    n = len(periodic)
    cart_sizes = periodic.groupby("_cart_pos", sort=True).size()
    cart_start = cart_sizes.cumsum() - cart_sizes            # row offset where each cart starts
    cart_group = (cart_start * groups // n).astype(int)        # group of the cart's first row
    periodic["release_hour"] = periodic["_cart_pos"].map(cart_group).astype(int)

    used = periodic["release_hour"].nunique()
    if used != groups:
        raise ValueError(f"Only {used} of {groups} periodic groups are non-empty; a cart is larger than a group.")
    periodic["released"] = 0
    cols = cfg.ONLINE_FILE_COLUMNS + ["release_hour", "released"]
    return periodic[cols].reset_index(drop=True)


def prepare_all(clean_df):
    """Runs every rule. Returns a dict of DataFrames plus statistics for the report."""
    prepared = add_sales_mode_and_store(clean_df)
    customers = build_customer_master_data(clean_df)
    products = build_product_master_data(clean_df)
    online = build_online_stream(prepared)
    periodic = build_periodic_groups(prepared)

    # Terminology: a "sales record" (= PDF "transaction", one line item) is one product row;
    # a "cart" is one invoice = one distinct transaction_id.
    group_records = periodic.groupby("release_hour").size()
    group_carts = periodic.groupby("release_hour")["transaction_id"].nunique()
    carts = prepared.drop_duplicates("transaction_id")
    cart_modes = carts["sales_mode"].value_counts()
    split_carts = int((periodic.groupby("transaction_id")["release_hour"].nunique() > 1).sum())
    stats = {
        "cleaned_sales_records": int(len(prepared)),
        "cleaned_carts": int(len(carts)),
        "online_sales_records": int(len(online)),
        "periodic_sales_records": int(len(periodic)),
        "online_sales_records_percent": round(100 * len(online) / len(prepared), 2),
        "periodic_sales_records_percent": round(100 * len(periodic) / len(prepared), 2),
        "online_carts": int(cart_modes.get(cfg.ONLINE, 0)),
        "periodic_carts": int(cart_modes.get(cfg.PERIODIC, 0)),
        "online_carts_percent": round(100 * cart_modes.get(cfg.ONLINE, 0) / len(carts), 2),
        "customers": int(len(customers)),
        "products": int(len(products)),
        "products_named_unknown": int((products["product_name"] == cfg.UNKNOWN_PRODUCT_NAME).sum()),
        "customer_partitions_expected": -(-len(customers) // cfg.PARTITION_SIZE),
        "product_partitions_expected": -(-len(products) // cfg.PARTITION_SIZE),
        "periodic_groups": int(group_records.size),
        "smallest_group_sales_records": int(group_records.min()),
        "largest_group_sales_records": int(group_records.max()),
        "smallest_group_carts": int(group_carts.min()),
        "largest_group_carts": int(group_carts.max()),
        "periodic_carts_split_across_groups": split_carts,
        "sales_records_per_store": {int(k): int(v) for k, v in prepared["store_id"].value_counts().sort_index().items()},
        "carts_per_store": {int(k): int(v) for k, v in carts["store_id"].value_counts().sort_index().items()},
    }
    return {"prepared": prepared, "customers": customers, "products": products,
            "online": online, "periodic": periodic, "stats": stats}


def write_outputs(result, data_dir):
    """Writes the three required CSV files and the statistics JSON."""
    online = result["online"].copy()
    online["event_time"] = online["event_time"].dt.strftime(cfg.EVENT_TIME_FORMAT)
    paths = {
        "online": os.path.join(data_dir, "online_sales_stream.csv"),
        "customers": os.path.join(data_dir, "customer_master_data.csv"),
        "products": os.path.join(data_dir, "product_master_data.csv"),
        "stats": os.path.join(data_dir, "preparation_stats.json"),
    }
    online.to_csv(paths["online"], index=False, encoding="utf-8")
    result["customers"].to_csv(paths["customers"], index=False, encoding="utf-8")
    result["products"].to_csv(paths["products"], index=False, encoding="utf-8")
    with open(paths["stats"], "w", encoding="utf-8") as f:
        json.dump(result["stats"], f, indent=2)
    return paths


def print_stats(stats):
    print("=" * 60)
    print("DATA PREPARATION")
    print("  (sales record = one product row / line item;  cart = one invoice / transaction_id)")
    print(f"  Cleaned               : {stats['cleaned_sales_records']:,} sales records in {stats['cleaned_carts']:,} carts")
    print(f"  Online                : {stats['online_sales_records']:,} sales records ({stats['online_sales_records_percent']}%) "
          f"in {stats['online_carts']:,} carts ({stats['online_carts_percent']}%)")
    print(f"  Periodic              : {stats['periodic_sales_records']:,} sales records ({stats['periodic_sales_records_percent']}%) "
          f"in {stats['periodic_carts']:,} carts")
    print(f"  Customers (Master Data): {stats['customers']:,} -> {stats['customer_partitions_expected']} partitions")
    print(f"  Products  (Master Data): {stats['products']:,} -> {stats['product_partitions_expected']} partitions")
    print(f"  Periodic groups: {stats['periodic_groups']} | sales records per group: smallest "
          f"{stats['smallest_group_sales_records']:,}, largest {stats['largest_group_sales_records']:,} | "
          f"carts split across groups: {stats['periodic_carts_split_across_groups']}")
    print(f"  Sales records per store: {stats['sales_records_per_store']}")
    print(f"  Carts per store        : {stats['carts_per_store']}")
    print("=" * 60)


if __name__ == "__main__":
    # Usage: python master_data.py "<path to Online Retail.xlsx>" "<Data folder>"
    from data_cleaning import run_cleaning
    if len(sys.argv) < 3:
        print('Usage: python master_data.py "<path to Online Retail.xlsx>" "<Data folder>"')
        sys.exit(1)
    excel_path, data_dir = sys.argv[1], sys.argv[2]
    clean_df, _ = run_cleaning(excel_path, os.path.join(data_dir, "cleaning_counts.json"))
    result = prepare_all(clean_df)
    print_stats(result["stats"])
    for name, path in write_outputs(result, data_dir).items():
        print(f"  wrote {path}")
