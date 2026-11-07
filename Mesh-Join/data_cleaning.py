"""
data_cleaning.py
Reads the original UCI 'Online Retail.xlsx' file and cleans it (assignment Section 3).

Rules (a transaction is KEPT only if all hold):
    1. quantity   > 0
    2. unit_price > 0
    3. customer_id is present
    4. transaction_id (invoice number) does not start with 'C'  (cancellation)

The Excel file is never modified; it is only read.
"""

import json
import os
import sys

import pandas as pd

# Original column -> project column (Section 5.1)
COLUMN_MAP = {
    "InvoiceNo": "transaction_id",
    "StockCode": "product_id",
    "Description": "product_name",
    "Quantity": "quantity",
    "InvoiceDate": "event_time",
    "UnitPrice": "unit_price",
    "CustomerID": "customer_id",
    "Country": "country",
}


def normalise_customer_id(value):
    """Excel stores CustomerID as a float (17850.0). Return '17850', or None if missing."""
    if pd.isna(value):
        return None
    text = str(value).strip()
    if text == "":
        return None
    number = float(text)
    if number != int(number):
        raise ValueError(f"Unexpected non-integer CustomerID: {value!r}")
    return str(int(number))


def clean_text(value):
    """Trim spaces; empty text becomes None."""
    if pd.isna(value):
        return None
    text = str(value).strip()
    return text if text else None


def load_raw(path):
    """Read the Excel file and rename the columns. IDs are read as text, not numbers."""
    df = pd.read_excel(path, dtype={"InvoiceNo": str, "StockCode": str})
    missing = [c for c in COLUMN_MAP if c not in df.columns]
    if missing:
        raise ValueError(f"Columns missing from the Excel file: {missing}")
    df = df[list(COLUMN_MAP)].rename(columns=COLUMN_MAP)

    # Data types
    df["transaction_id"] = df["transaction_id"].map(clean_text)
    df["product_id"] = df["product_id"].map(clean_text)
    df["product_name"] = df["product_name"].map(clean_text)
    df["country"] = df["country"].map(clean_text)
    df["customer_id"] = df["customer_id"].map(normalise_customer_id)
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["event_time"] = pd.to_datetime(df["event_time"], errors="coerce")
    return df


def clean_transactions(df):
    """
    Apply the four rules. Returns (clean_df, stats).
    stats also shows how many rows each rule removed when the rules are applied
    in the order listed above (a row breaking several rules is counted once, at the first one).
    """
    stats = {"before_cleaning": int(len(df))}

    rules = [
        ("removed_quantity_not_positive", lambda d: d["quantity"] > 0),
        ("removed_unit_price_not_positive", lambda d: d["unit_price"] > 0),
        ("removed_missing_customer_id", lambda d: d["customer_id"].notna()),
        ("removed_cancellation_invoice", lambda d: ~d["transaction_id"].fillna("").str.upper().str.startswith("C")),
    ]
    current = df
    for name, keep in rules:
        mask = keep(current).fillna(False).astype(bool)
        stats[name] = int((~mask).sum())
        current = current[mask]

    # Safety check: rows needed later must have a transaction id, product id and time.
    bad = current["transaction_id"].isna() | current["product_id"].isna() | current["event_time"].isna()
    stats["removed_missing_key_fields"] = int(bad.sum())
    current = current[~bad]

    clean_df = current.reset_index(drop=True).copy()
    clean_df["quantity"] = clean_df["quantity"].astype("int64")
    stats["after_cleaning"] = int(len(clean_df))
    stats["removed_total"] = stats["before_cleaning"] - stats["after_cleaning"]
    return clean_df, stats


def print_counts(stats):
    print("=" * 60)
    print("DATA CLEANING")
    print("  (counts are sales records = product rows, the 'transactions' of Section 2)")
    print(f"  Transactions before cleaning : {stats['before_cleaning']:,}")
    print(f"  Transactions after cleaning  : {stats['after_cleaning']:,}")
    print(f"  Removed in total             : {stats['removed_total']:,}")
    for key, value in stats.items():
        if key.startswith("removed_") and key != "removed_total":
            print(f"    - {key.replace('removed_', '').replace('_', ' ')}: {value:,}")
    print("=" * 60)


def run_cleaning(excel_path, counts_path=None):
    """Read, clean, print counts, and optionally save the counts as JSON for the report."""
    raw = load_raw(excel_path)
    clean_df, stats = clean_transactions(raw)
    print_counts(stats)
    if counts_path:
        stats_out = dict(stats)
        stats_out["source_file"] = os.path.basename(excel_path)
        stats_out["event_time_min"] = str(clean_df["event_time"].min())
        stats_out["event_time_max"] = str(clean_df["event_time"].max())
        with open(counts_path, "w", encoding="utf-8") as f:
            json.dump(stats_out, f, indent=2)
        print(f"Cleaning counts saved to {counts_path}")
    return clean_df, stats


if __name__ == "__main__":
    # Usage: python data_cleaning.py "<path to Online Retail.xlsx>" [counts.json]
    if len(sys.argv) < 2:
        print('Usage: python data_cleaning.py "<path to Online Retail.xlsx>" [counts.json]')
        sys.exit(1)
    run_cleaning(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
