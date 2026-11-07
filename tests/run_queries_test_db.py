"""
Runs Queries-DW/olap_queries.sql against the TEST database only (retail_dw_test) and checks the
results independently. retail_dw is opened READ ONLY just to prove its row counts do not change.

    py tests/run_queries_test_db.py

Only SELECT/WITH statements and the Q20 view statements are allowed; the script's
"use retail_dw" line is skipped (the connection already points at the test database).
"""

import os
import sys
import time
from collections import Counter, defaultdict
from decimal import Decimal
from itertools import combinations

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import database as db  # noqa: E402
import integration_dw_real as idr  # noqa: E402
import query_reference as qr  # noqa: E402

SQL_FILE = os.path.join(PROJECT, "Queries-DW", "olap_queries.sql")
LABELS = [f"Q{i}" for i in range(1, 20)] + ["Q20 drop view", "Q20 create view", "Q20"]
D = Decimal


def text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


class Result:
    def __init__(self):
        self.failed = []

    def check(self, ok, msg):
        print(f"    {'PASS' if ok else 'FAIL'}  {msg}")
        if not ok:
            self.failed.append(msg)


def statements():
    with open(SQL_FILE, encoding="utf-8") as f:
        stmts = db.split_sql_script(f.read())
    stmts = [s for s in stmts if not s.lower().startswith("use ")]
    try:
        qr.check_script_statements(stmts)
    except ValueError as e:
        raise SystemExit(f"Refusing to run the script: {e}")
    if len(stmts) != len(LABELS):
        raise SystemExit(f"expected {len(LABELS)} statements, found {len(stmts)}")
    return stmts


def growth_ok(rows, cur_i, prev_i, pct_i):
    for r in rows:
        if r[prev_i] is None:
            if r[pct_i] is not None:
                return False
        elif round((D(r[cur_i]) - D(r[prev_i])) / D(r[prev_i]) * 100, 2) != D(r[pct_i]):
            return False
    return True


def main():
    test, real = idr.ask_settings()
    res = Result()
    real_conn = idr.read_only_connection(real)
    real_before = idr.fresh_counts(real_conn)
    conn = db.connect(test)
    print(f"Connected to: {qr.assert_scratch_database(conn, test['database'])}")

    facts = [tuple(text(v) for v in r) for r in db.fetch_all(conn, """
        SELECT f.transaction_id, f.product_key, f.revenue, t.full_date, f.quantity
        FROM Fact_Sales f JOIN Dim_Time t ON t.time_key = f.time_key""")]
    total = sum((r[2] for r in facts), D(0))
    span = db.fetch_one(conn, """SELECT MIN(t.full_date), MAX(t.full_date), COUNT(DISTINCT t.year, t.month),
                                       COUNT(DISTINCT t.year, t.quarter), COUNT(DISTINCT t.season), COUNT(DISTINCT t.day_type)
                                FROM Fact_Sales f JOIN Dim_Time t ON t.time_key = f.time_key""")
    print(f"Test data: {len(facts):,} facts, SUM(revenue) {total}, dates {span[0]} .. {span[1]}, months {span[2]}, "
          f"quarters {span[3]}, seasons {span[4]}, day types {span[5]}")

    out = {}
    for label, sql in zip(LABELS, statements()):
        c = conn.cursor()
        started = time.perf_counter()
        c.execute(sql)
        rows = [tuple(text(v) for v in r) for r in c.fetchall()] if c.with_rows else []
        cols = [d[0] for d in c.description] if c.with_rows else []
        c.close()
        conn.commit()
        out[label] = (cols, rows)
        print(f"\n{label}: {len(rows):,} rows in {time.perf_counter() - started:.2f} s  columns {cols}")
        for r in rows[:4]:
            print("      ", r)

    print("\n" + "=" * 70 + "\nIndependent checks")

    def col(label, name):
        cols, rows = out[label]
        i = cols.index(name)
        return [r[i] for r in rows]

    for label, name in (("Q2", "total_purchase_amount"), ("Q3", "total_sales"), ("Q4", "total_purchase_amount"),
                        ("Q10", "total_sales"), ("Q13", "product_revenue"), ("Q14", "total_sales"),
                        ("Q18", "full_year_revenue"), ("Q20", "total_sales")):
        s = sum((D(v) for v in col(label, name)), D(0))
        res.check(s == total, f"{label}: SUM({name}) = {s} equals SUM(Fact_Sales.revenue)")

    cols, rows = out["Q14"]
    res.check(all(sum(D(r[i]) for i in range(2, 6)) == D(r[6]) for r in rows), "Q14: spring+summer+fall+winter = total per product")
    cols, rows = out["Q18"]
    res.check(all(D(r[4]) + D(r[6]) == D(r[8]) and r[3] + r[5] == r[7] for r in rows), "Q18: H1 + H2 = full year (revenue and quantity)")
    cols, rows = out["Q10"]
    res.check(all(D(r[1]) + D(r[2]) == D(r[3]) for r in rows), "Q10: weekday + weekend = total per age group")

    cols, rows = out["Q17"]
    grand = [r for r in rows if r[0] == "GRAND TOTAL"]
    res.check(len(grand) == 1 and D(grand[0][6]) == total, f"Q17: one GRAND TOTAL row = {grand[0][6] if grand else None}")
    products = sum((D(r[6]) for r in rows if r[0] == "PRODUCT"), D(0))
    res.check(products == total and {r[0] for r in rows} == {"PRODUCT", "SUPPLIER SUBTOTAL", "STORE SUBTOTAL", "YEAR TOTAL", "GRAND TOTAL"},
              "Q17: product rows add up to the total; all ROLLUP levels present")

    cols, rows = out["Q7"]
    res.check(abs(sum(D(r[2]) * r[3] for r in rows) - total) < D("0.01") * len(facts) and sum(r[3] for r in rows) == len(facts),
              "Q7: averages x transactions reproduce total revenue and count")

    for label, cur_name, prev_name, pct_name in (("Q9", "monthly_sales", "previous_month_sales", "growth_percent"),
                                                 ("Q12", "quarterly_revenue", "previous_quarter_revenue", "growth_percent"),
                                                 ("Q15", "monthly_revenue", "previous_month_revenue", "volatility_percent")):
        cols, rows = out[label]
        res.check(growth_ok(rows, cols.index(cur_name), cols.index(prev_name), cols.index(pct_name)),
                  f"{label}: % change = (current - previous) / previous x 100 on every row "
                  f"({sum(1 for r in rows if r[cols.index(prev_name)] is not None)} rows have a previous period)")

    cols, rows = out["Q1"]
    by_type = defaultdict(set)
    for r in rows:
        by_type[r[0]].add(r[1])
    res.check(all(ranks <= {1, 2, 3, 4, 5} for ranks in by_type.values()), f"Q1: at most 5 ranked products per day type {dict(by_type)}")
    sums = defaultdict(D)
    for r in rows:
        sums[(r[0], r[2])] += D(r[8])
    res.check(all(sums[(r[0], r[2])] == D(r[4]) for r in rows), "Q1: monthly drill-down adds up to each product's day-type total")
    cols, rows = out["Q11"]
    per = Counter((r[0], r[1], r[3]) for r in rows)
    res.check(all(n <= 5 for n in per.values()), f"Q11: at most 5 products per month and day type ({len(per)} month/day-type groups)")
    cols, rows = out["Q5"]
    res.check(all(r[1] <= 5 for r in rows), "Q5: only ranks 1-5")
    cols, rows = out["Q8"]
    res.check(all(n <= 3 for n in Counter(r[0] for r in rows).values()), "Q8: at most the three city categories per product category")

    # Q16 recomputed in Python: distinct carts per unordered product pair
    carts = defaultdict(set)
    for tid, pkey, *_ in facts:
        carts[tid].add(pkey)
    pairs = Counter()
    for items in carts.values():
        pairs.update(combinations(sorted(items), 2))
    top = sorted(pairs.values(), reverse=True)[:5]
    cols, rows = out["Q16"]
    res.check([r[4] for r in rows] == top, f"Q16: top-5 distinct-cart counts {[r[4] for r in rows]} = Python {top}")
    print(f"      ({len(carts):,} carts, {len(pairs):,} distinct product pairs)")

    # Q19 recomputed in Python
    daily = defaultdict(D)
    for _, pkey, rev, day, _q in facts:
        daily[(pkey, day)] += D(rev)
    per_product = defaultdict(list)
    for (pkey, day), v in daily.items():
        per_product[pkey].append(v)
    spikes = {(pkey, day) for (pkey, day), v in daily.items()
              if v > 2 * (sum(per_product[pkey], D(0)) / len(per_product[pkey]))}
    cols, rows = out["Q19"]
    key_of = {text(r[1]): r[0] for r in db.fetch_all(conn, "SELECT product_key, product_id FROM Dim_Product")}
    sql_spikes = {(key_of[r[0]], r[2]) for r in rows}
    res.check(sql_spikes == spikes, f"Q19: {len(rows)} spike days = Python recomputation ({len(spikes)})")

    cols, rows = out["Q20"]
    order = [(r[0], r[1], r[2]) for r in rows]
    res.check(order == sorted(order), "Q20: rows read from the view are ordered by store name, then year and quarter")
    view = db.fetch_one(conn, "SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_SCHEMA = DATABASE() "
                              "AND TABLE_NAME = 'store_quarterly_sales'")[0]
    res.check(view == 1, "Q20: view STORE_QUARTERLY_SALES exists in the test database")

    cols, rows = out["Q6"]
    res.check(len({(r[2], r[3]) for r in rows}) <= 6, f"Q6: months shown {sorted({(r[2], r[3]) for r in rows})} (latest six at most)")

    res.check(idr.fresh_counts(real_conn) == real_before, f"{real['database']} row counts unchanged")
    conn.close()
    real_conn.rollback()
    real_conn.close()
    print("-" * 70)
    print("OLAP QUERY TEST (retail_dw_test):", "FAILED" if res.failed else "PASSED")
    return 1 if res.failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except db.MySQLError as e:
        print(f"MySQL ERROR: {e}")
        sys.exit(1)
