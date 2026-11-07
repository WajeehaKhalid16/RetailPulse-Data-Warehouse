"""
Known-answer fixture and an independent Python reference for the 20 OLAP queries.
No database here: the MySQL runner (run_queries_known_answers.py) loads FIXTURE into a test
database, runs Queries-DW/olap_queries.sql and compares every query with reference(FIXTURE).

The fixture covers both loaded years (Dec 2010 and 2011), all 13 months, five quarters, four
seasons, weekdays and Sundays, and contains designed cases with known answers:
  * Q9  category Garden: sales in Feb 2011, none in Mar 2011, sales in Apr 2011
  * Q12 store 4 (Birmingham Bullring): no sales in 2011 Q2
  * Q15 pair Manchester Arndale + Atlantic Gifts Ltd: no sales in Jul 2011
  * Q16 30 carts each holding PR1 twice and PR2 once  -> pair counted 30 times, not 60
  * Q19 product SP1: 10, 10, 10 then 100 on 2 May 2011 -> one spike (avg 32.5);
        product ONE1 sold on one day only -> no spike
  * Q5  category Party: occupations tie at 5th place (30 and 30) -> exactly five rows
  * Q11 Sunday sales in June 2011: RK5 and RK6 tie for 5th place -> RK5 (lower product_id)
  * Q13/Q17 two products named "TWIN NAME" from the same supplier and store
"""

from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from itertools import combinations
import re

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "Mesh-Join"))
import config as cfg  # noqa: E402
from time_dimension import time_parts  # noqa: E402

D = Decimal

# customer_id, gender, age_group, occupation, city_category, stay_in_current_city_years, marital_status
CUSTOMERS = [
    ("90001", "Male", "0-17", "Student", "A", "0", "Single"),
    ("90002", "Female", "18-25", "Engineer", "B", "1", "Married"),
    ("90003", "Male", "26-35", "Teacher", "C", "2", "Single"),
    ("90004", "Female", "36-45", "Executive", "A", "3", "Married"),
    ("90005", "Male", "46-50", "Clerk", "B", "4+", "Single"),
    ("90006", "Female", "51-55", "Healthcare", "C", "0", "Married"),
    ("90007", "Male", "55+", "Retail", "A", "1", "Single"),
]
# product_id, product_name, product_category, supplier_id, unit price used for its revenue
PRODUCTS = [
    ("G01", "GRID ITEM 01", "Home Decor", "SUP01", D("1.500")),
    ("G02", "GRID ITEM 02", "Kitchen", "SUP02", D("2.250")),
    ("G03", "GRID ITEM 03", "Stationery", "SUP03", D("3.000")),
    ("G04", "GRID ITEM 04", "Toys", "SUP04", D("3.750")),
    ("G05", "GRID ITEM 05", "Garden", "SUP05", D("4.500")),
    ("G06", "GRID ITEM 06", "Bags", "SUP01", D("5.250")),
    ("G07", "GRID ITEM 07", "Jewelry", "SUP02", D("6.000")),
    ("G08", "GRID ITEM 08", "Seasonal Gifts", "SUP03", D("6.750")),
    ("TW1", "TWIN NAME", "Toys", "SUP01", D("12.500")),
    ("TW2", "TWIN NAME", "Toys", "SUP01", D("7.500")),
    ("SP1", "SPIKE ITEM", "Kitchen", "SUP03", D("10.000")),
    ("ONE1", "ONE DAY ITEM", "Kitchen", "SUP03", D("50.000")),
    ("PTY", "PARTY ITEM", "Party", "SUP04", D("10.000")),
    ("RK1", "RANK ITEM 1", "Other", "SUP05", D("100.000")),
    ("RK2", "RANK ITEM 2", "Other", "SUP05", D("90.000")),
    ("RK3", "RANK ITEM 3", "Other", "SUP05", D("80.000")),
    ("RK4", "RANK ITEM 4", "Other", "SUP05", D("70.000")),
    ("RK5", "RANK ITEM 5", "Other", "SUP05", D("60.000")),
    ("RK6", "RANK ITEM 6", "Other", "SUP05", D("60.000")),
    ("PR1", "PAIR ITEM A", "Bags", "SUP02", D("1.000")),
    ("PR2", "PAIR ITEM B", "Bags", "SUP02", D("2.000")),
]
SUPPLIER_NAME = dict(cfg.SUPPLIERS)
PRODUCT = {p[0]: p for p in PRODUCTS}
CUSTOMER = {c[0]: c for c in CUSTOMERS}
# surrogate keys deliberately different from business ids and in a known order
CUSTOMER_KEY = {c[0]: 101 + i for i, c in enumerate(CUSTOMERS)}
PRODUCT_KEY = {p[0]: 201 + i for i, p in enumerate(PRODUCTS)}
SUPPLIER_KEY = {s: 301 + i for i, (s, _) in enumerate(cfg.SUPPLIERS)}
STORE_KEY = {sid: 400 + sid for sid in cfg.STORES}
GRID = [p[0] for p in PRODUCTS[:8]]
MONTHS = [(2010, 12)] + [(2011, m) for m in range(1, 13)]


def first_day(year, month, weekend):
    last = 23 if (year, month) == (2010, 12) else 9 if (year, month) == (2011, 12) else 28
    for d in range(1, last + 1):
        dow = date(year, month, d).isoweekday()
        if (dow == 7) if weekend else (dow <= 5):
            return date(year, month, d)
    raise ValueError((year, month, weekend))


def build_fixture():
    """List of fact dicts (business keys + stored revenue). Deterministic."""
    facts = []

    def add(tid, cust, pid, store, when, qty, revenue=None):
        price = PRODUCT[pid][4]
        facts.append({"source_record_id": f"{'ON' if store == 1 else 'PE'}-{len(facts) + 1}", "transaction_id": tid,
                      "customer_id": cust, "product_id": pid, "store_id": store, "supplier_id": PRODUCT[pid][3],
                      "event_time": when, "quantity": qty,
                      "revenue": revenue if revenue is not None else (D(qty) * price).quantize(D("0.001"))})

    for mi, (y, m) in enumerate(MONTHS):
        for weekend in (False, True):
            if (y, m) == (2011, 6) and weekend:
                continue                                   # reserved for the Q11 tie case
            day = first_day(y, m, weekend)
            for s in range(1, 6):
                if s == 4 and (y, m) in ((2011, 4), (2011, 5), (2011, 6)):
                    continue                               # Q12 gap: store 4 has no 2011 Q2
                k = mi * 5 + s
                cust = CUSTOMERS[(k + day.day) % 7][0]
                for j, pid in enumerate((GRID[k % 8], GRID[(k + 1) % 8])):
                    if pid == "G05" and (y, m) == (2011, 3):
                        continue                           # Q9 gap: Garden has no March 2011
                    if s == 3 and PRODUCT[pid][3] == "SUP02" and (y, m) == (2011, 7):
                        continue                           # Q15 gap: store 3 + SUP02 no July 2011
                    add(f"T{y}{m:02d}{day.day:02d}S{s}{'W' if weekend else 'D'}", cust, pid, s,
                        datetime(y, m, day.day, 10 + j), 1 + k % 4)
    # Q9: Garden sold in Feb and Apr 2011 (around the missing March)
    add("XG-FEB", "90002", "G05", 2, datetime(2011, 2, 15, 11), 2)
    add("XG-APR", "90002", "G05", 2, datetime(2011, 4, 12, 11), 3)
    # Q15: store 3 + SUP02 sold in Jun and Aug 2011 (around the missing July)
    add("XS-JUN", "90003", "G02", 3, datetime(2011, 6, 14, 12), 2)
    add("XS-AUG", "90003", "G02", 3, datetime(2011, 8, 16, 12), 4)
    # Q16: 30 carts, each PR1 on two lines + PR2 once (12 Jan 2011, Wednesday)
    for i in range(30):
        tid = f"XPAIR{i:02d}"
        cust = CUSTOMERS[i % 7][0]
        add(tid, cust, "PR1", 1, datetime(2011, 1, 12, 9), 1)
        add(tid, cust, "PR1", 1, datetime(2011, 1, 12, 9), 2)
        add(tid, cust, "PR2", 1, datetime(2011, 1, 12, 9), 1)
    # Q19: SP1 10, 10, 10, 100 -> spike on 2 May 2011; ONE1 sold on one day only
    for when, qty in ((datetime(2011, 2, 1, 14), 1), (datetime(2011, 3, 1, 14), 1),
                      (datetime(2011, 4, 1, 14), 1), (datetime(2011, 5, 2, 14), 10)):
        add(f"XSPIKE{when:%m%d}", "90004", "SP1", 5, when, qty)
    add("XONE", "90004", "ONE1", 5, datetime(2011, 3, 15, 14), 1)
    # Q5: category Party - occupations 70, 60, 50, 40, 30 (Clerk), 30 (Healthcare), 10
    for cust, qty in (("90001", 7), ("90002", 6), ("90003", 5), ("90004", 4), ("90005", 3), ("90006", 3), ("90007", 1)):
        add(f"XPARTY{cust}", cust, "PTY", 2, datetime(2011, 8, 10, 13), qty)
    # Q11: Sunday 5 June 2011 - RK1..RK6 revenues 100, 90, 80, 70, 60, 60
    for i, pid in enumerate(("RK1", "RK2", "RK3", "RK4", "RK5", "RK6")):
        add(f"XRANK{i}", "90005", pid, 2, datetime(2011, 6, 5, 15), 1)
    # Q13 / Q17: two products named TWIN NAME, same supplier, same store, Sep 2011
    add("XTWIN1", "90006", "TW1", 2, datetime(2011, 9, 7, 16), 1)
    add("XTWIN2", "90006", "TW2", 2, datetime(2011, 9, 7, 16), 1)
    return facts


FIXTURE = build_fixture()


# ------------------------------------------------------------------ reference implementation
def q2(x):
    return x.quantize(D("0.01"), rounding=ROUND_HALF_UP)


def enrich(facts):
    out = []
    for f in facts:
        t = time_parts(f["event_time"])
        c, p = CUSTOMER[f["customer_id"]], PRODUCT[f["product_id"]]
        store_name, _city = cfg.STORES[f["store_id"]]
        out.append({**f, **t, "gender": c[1], "age_group": c[2], "occupation": c[3], "city_category": c[4],
                    "stay": c[5], "marital_status": c[6], "product_name": p[1], "product_category": p[2],
                    "product_key": PRODUCT_KEY[f["product_id"]], "store_name": store_name,
                    "supplier_name": SUPPLIER_NAME[f["supplier_id"]]})
    return out


def sums(rows, key):
    acc = defaultdict(lambda: D(0))
    for r in rows:
        acc[key(r)] += r["revenue"]
    return acc


def growth_rows(series, index_of):
    """series: {group: {(period...): value}} -> rows with previous value / % only for the adjacent period."""
    out = []
    for group, periods in series.items():
        prev = None
        for period in sorted(periods):
            value = periods[period]
            if prev is not None and index_of(prev[0]) == index_of(period) - 1:
                out.append((group, period, value, prev[1], (value - prev[1]) / prev[1] * 100))
            else:
                out.append((group, period, value, None, None))
            prev = (period, value)
    return out


def reference(facts):
    F = enrich(facts)
    R = {}
    # Q1
    rows = []
    for dt in ("Weekday", "Weekend"):
        tot = sums([f for f in F if f["day_type"] == dt], lambda f: f["product_id"])
        top = sorted(tot, key=lambda pid: (-tot[pid], pid))[:5]
        for rank, pid in enumerate(top, 1):
            monthly = sums([f for f in F if f["day_type"] == dt and f["product_id"] == pid],
                           lambda f: (f["year"], f["month"], f["month_name"]))
            for (y, m, mn), v in monthly.items():
                rows.append((dt, rank, pid, PRODUCT[pid][1], tot[pid], y, m, mn, v))
    R["Q1"] = rows
    # Q2
    g = sums(F, lambda f: (f["gender"], f["age_group"], f["city_category"]))
    ga = sums(F, lambda f: (f["gender"], f["age_group"]))
    R["Q2"] = [(*k, v, ga[k[:2]]) for k, v in g.items()]
    # Q3
    R["Q3"] = [(*k, v) for k, v in sums(F, lambda f: (f["product_category"], f["occupation"])).items()]
    # Q4
    R["Q4"] = [(gn, a, y, q, f"{y}-Q{q}", v) for (gn, a, y, q), v in
               sums(F, lambda f: (f["gender"], f["age_group"], f["year"], f["quarter"])).items()]
    # Q5
    rows = []
    co = sums(F, lambda f: (f["product_category"], f["occupation"]))
    for cat in {k[0] for k in co}:
        occ = sorted([k[1] for k in co if k[0] == cat], key=lambda o: (-co[(cat, o)], o))[:5]
        rows += [(cat, i, o, co[(cat, o)]) for i, o in enumerate(occ, 1)]
    R["Q5"] = rows
    # Q6
    last = max(f["year"] * 12 + f["month"] for f in F)
    six = [f for f in F if last - 5 <= f["year"] * 12 + f["month"] <= last]
    R["Q6"] = [(*k, v) for k, v in sums(six, lambda f: (f["city_category"], f["marital_status"], f["year"],
                                                        f["month"], f["month_name"])).items()]
    # Q7
    grp = defaultdict(list)
    for f in F:
        grp[(f["stay"], f["gender"])].append(f["revenue"])
    R["Q7"] = [(*k, q2(sum(v) / len(v)), len(v)) for k, v in grp.items()]
    # Q8
    cc = sums(F, lambda f: (f["product_category"], f["city_category"]))
    R["Q8"] = [(cat, 1 + sum(1 for k2, v2 in cc.items() if k2[0] == cat and v2 > v), city, v) for (cat, city), v in cc.items()]
    # Q9
    series = defaultdict(dict)
    for (cat, y, m, mn), v in sums(F, lambda f: (f["product_category"], f["year"], f["month"], f["month_name"])).items():
        series[cat][(y, m, mn)] = v
    R["Q9"] = [(cat, y, m, mn, v, p, None if g_ is None else q2(g_))
               for cat, (y, m, mn), v, p, g_ in growth_rows(series, lambda per: per[0] * 12 + per[1])]
    # Q10
    rows = []
    for age in {f["age_group"] for f in F}:
        sel = [f for f in F if f["age_group"] == age]
        wd = sum((f["revenue"] for f in sel if f["day_type"] == "Weekday"), D(0))
        we = sum((f["revenue"] for f in sel if f["day_type"] == "Weekend"), D(0))
        rows.append((age, wd, we, wd + we, q2(we / (wd + we) * 100)))
    R["Q10"] = rows
    # Q11
    rows = []
    mp = sums(F, lambda f: (f["year"], f["month"], f["month_name"], f["day_type"], f["product_id"]))
    for grp_key in {k[:4] for k in mp}:
        top = sorted([k[4] for k in mp if k[:4] == grp_key], key=lambda pid: (-mp[(*grp_key, pid)], pid))[:5]
        rows += [(*grp_key, i, pid, PRODUCT[pid][1], mp[(*grp_key, pid)]) for i, pid in enumerate(top, 1)]
    R["Q11"] = rows
    # Q12
    series = defaultdict(dict)
    for (sid, sn, y, q), v in sums(F, lambda f: (f["store_id"], f["store_name"], f["year"], f["quarter"])).items():
        series[(sid, sn)][(y, q)] = v
    R["Q12"] = [(sn, y, q, f"{y}-Q{q}", v, p, None if g_ is None else q2(g_))
                for (sid, sn), (y, q), v, p, g_ in growth_rows(series, lambda per: per[0] * 4 + per[1])]
    # Q13
    sp = sums(F, lambda f: (f["store_name"], f["supplier_name"], f["product_name"]))
    sup = sums(F, lambda f: (f["store_name"], f["supplier_name"]))
    st = sums(F, lambda f: f["store_name"])
    R["Q13"] = [(s_, su, pn, v, sup[(s_, su)], q2(sup[(s_, su)] / st[s_] * 100)) for (s_, su, pn), v in sp.items()]
    # Q14
    rows = []
    for pid in {f["product_id"] for f in F}:
        sel = [f for f in F if f["product_id"] == pid]
        seasons = [sum((f["revenue"] for f in sel if f["season"] == s_), D(0)) for s_ in ("Spring", "Summer", "Fall", "Winter")]
        rows.append((pid, PRODUCT[pid][1], *seasons, sum(seasons)))
    R["Q14"] = rows
    # Q15
    series = defaultdict(dict)
    for (sid, sn, sup_id, sup_n, y, m), v in sums(F, lambda f: (f["store_id"], f["store_name"], f["supplier_id"],
                                                                 f["supplier_name"], f["year"], f["month"])).items():
        series[(sid, sn, sup_id, sup_n)][(y, m)] = v
    R["Q15"] = [(sn, sup_n, y, m, v, p, None if g_ is None else q2(g_))
                for (sid, sn, sup_id, sup_n), (y, m), v, p, g_ in growth_rows(series, lambda per: per[0] * 12 + per[1])]
    # Q16 (product_1 = the product with the lower product_key, as in the SQL)
    carts = defaultdict(set)
    for f in F:
        carts[f["transaction_id"]].add(f["product_key"])
    pairs = Counter()
    for keys in carts.values():
        pairs.update(combinations(sorted(keys), 2))
    by_key = {PRODUCT_KEY[p]: p for p in PRODUCT}
    rows = [(by_key[a], PRODUCT[by_key[a]][1], by_key[b], PRODUCT[by_key[b]][1], n) for (a, b), n in pairs.items()]
    R["Q16"] = sorted(rows, key=lambda r: (-r[4], r[0], r[2]))[:5]
    # Q17
    rows = []
    for (y, s_, su, pid), v in sums(F, lambda f: (f["year"], f["store_name"], f["supplier_name"], f["product_id"])).items():
        rows.append(("PRODUCT", y, s_, su, pid, PRODUCT[pid][1], v))
    for (y, s_, su), v in sums(F, lambda f: (f["year"], f["store_name"], f["supplier_name"])).items():
        rows.append(("SUPPLIER SUBTOTAL", y, s_, su, None, None, v))
    for (y, s_), v in sums(F, lambda f: (f["year"], f["store_name"])).items():
        rows.append(("STORE SUBTOTAL", y, s_, None, None, None, v))
    for y, v in sums(F, lambda f: f["year"]).items():
        rows.append(("YEAR TOTAL", y, None, None, None, None, v))
    rows.append(("GRAND TOTAL", None, None, None, None, None, sum((f["revenue"] for f in F), D(0))))
    R["Q17"] = rows
    # Q18
    rows = []
    for y, pid in {(f["year"], f["product_id"]) for f in F}:
        sel = [f for f in F if f["year"] == y and f["product_id"] == pid]
        h1 = [f for f in sel if f["half_year"] == "H1"]
        h2 = [f for f in sel if f["half_year"] == "H2"]
        rows.append((y, pid, PRODUCT[pid][1], sum(f["quantity"] for f in h1), sum((f["revenue"] for f in h1), D(0)),
                     sum(f["quantity"] for f in h2), sum((f["revenue"] for f in h2), D(0)),
                     sum(f["quantity"] for f in sel), sum((f["revenue"] for f in sel), D(0))))
    R["Q18"] = rows
    # Q19
    daily = sums(F, lambda f: (f["product_id"], f["full_date"]))
    per = defaultdict(list)
    for (pid, _d), v in daily.items():
        per[pid].append(v)
    rows = []
    for (pid, d_), v in daily.items():
        avg = sum(per[pid]) / len(per[pid])
        if v > 2 * avg:
            rows.append((pid, PRODUCT[pid][1], d_, v, avg.quantize(D("0.001"), rounding=ROUND_HALF_UP), q2(v / avg), len(per[pid])))
    R["Q19"] = rows
    # Q20 (ordered by store name, then year and quarter)
    sq = sums(F, lambda f: (f["store_name"], f["year"], f["quarter"]))
    R["Q20"] = [(s_, y, q, f"{y}-Q{q}", v) for (s_, y, q), v in sorted(sq.items())]
    return R


# Leading key columns per query (text/rank/period identifiers, compared as exact text).
KEY_COLUMNS = {"Q1": 4, "Q2": 3, "Q3": 2, "Q4": 5, "Q5": 3, "Q6": 5, "Q7": 2, "Q8": 3, "Q9": 4, "Q10": 1,
               "Q11": 7, "Q12": 4, "Q13": 3, "Q14": 2, "Q15": 4, "Q16": 4, "Q17": 6, "Q18": 3, "Q19": 3, "Q20": 4}
EXTRA_KEY_COLUMNS = {"Q1": (5, 6, 7)}      # Q1 rows are also keyed by year, month, month_name
ORDERED = {"Q16", "Q20"}                    # these must match row by row, in order

# Columns that are ROUNDED or CALCULATED in SQL (averages, percentages, growth, ratios) and the
# tolerance allowed for them: one unit in the last rounded decimal place, because MySQL rounds the
# intermediate decimal division before the final ROUND(). EVERY other numeric column - counts,
# quantities and money sums of the stored revenue - must match EXACTLY (as Decimal).
APPROX_COLUMNS = {
    "Q7": {2: D("0.01")},                    # average_purchase_amount = round(avg, 2)
    "Q9": {6: D("0.01")},                    # growth_percent
    "Q10": {4: D("0.01")},                   # weekend_share_percent
    "Q12": {6: D("0.01")},                   # growth_percent
    "Q13": {5: D("0.01")},                   # supplier_contribution_percent
    "Q15": {6: D("0.01")},                   # volatility_percent
    "Q19": {4: D("0.001"), 5: D("0.01")},    # average_daily_revenue (3 dp), times_average (2 dp)
}


def _norm(v):
    return "" if v is None else str(v)


def values_equal(a, b, tolerance=None):
    """NULL only equals NULL; text exactly; numbers exactly as Decimal unless a tolerance is given."""
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, str) or isinstance(b, str):
        return str(a) == str(b)
    da, db_ = D(str(a)), D(str(b))
    return da == db_ if tolerance is None else abs(da - db_) <= tolerance


def compare(name, sql_rows, ref_rows):
    """Returns a list of problems (empty = SQL result equals the reference)."""
    key_idx = list(range(KEY_COLUMNS[name])) + list(EXTRA_KEY_COLUMNS.get(name, ()))
    approx = APPROX_COLUMNS.get(name, {})

    def key_of(row):
        return tuple(_norm(row[i]) for i in key_idx)

    def same_row(s_row, r_row):
        if len(s_row) != len(r_row):
            return False
        return all(values_equal(s_row[i], r_row[i], approx.get(i)) for i in range(len(r_row)) if i not in key_idx)

    problems = []
    if len(sql_rows) != len(ref_rows):
        problems.append(f"{name}: {len(sql_rows)} rows from SQL, {len(ref_rows)} expected")
    if name in ORDERED:
        for i, (s_row, r_row) in enumerate(zip(sql_rows, ref_rows)):
            if key_of(s_row) != key_of(r_row) or not same_row(s_row, r_row):
                problems.append(f"{name} row {i + 1}: {s_row} != expected {r_row}")
        return problems[:10]
    sql_map, ref_map = {}, {}
    for rows, target in ((sql_rows, sql_map), (ref_rows, ref_map)):
        for row in rows:
            k = key_of(row)
            if k in target:
                problems.append(f"{name}: duplicate key {k}")
            target[k] = row
    missing, unexpected = set(ref_map) - set(sql_map), set(sql_map) - set(ref_map)
    if missing or unexpected:
        problems.append(f"{name}: missing {sorted(missing)[:3]} unexpected {sorted(unexpected)[:3]}")
    for k in sorted(set(ref_map) & set(sql_map)):
        if not same_row(sql_map[k], ref_map[k]):
            problems.append(f"{name}: {sql_map[k]} != expected {ref_map[k]}")
    return problems[:10]


ALLOWED_VIEW_DROP = "drop view if exists store_quarterly_sales"
ALLOWED_VIEW_CREATE = "create view store_quarterly_sales as select "
FORBIDDEN_WORDS = re.compile(r"\b(insert|update|delete|drop|truncate|alter|create|grant|revoke|rename|replace|call|load|"
                             r"handler|lock|unlock|set|use|commit|rollback|savepoint|outfile|dumpfile|kill|shutdown)\b")


def check_script_statements(statements):
    """
    The query script may contain only: SELECT / WITH queries, exactly one
    'drop view if exists STORE_QUARTERLY_SALES' and one 'create view STORE_QUARTERLY_SALES as select ...'.
    Anything else that could change or destroy data is refused (raises ValueError).
    The caller removes the script's leading 'use retail_dw' line before calling this.
    """
    kinds = []
    for stmt in statements:
        norm = " ".join(stmt.split()).lower()
        if norm == ALLOWED_VIEW_DROP:
            kinds.append("drop view")
            continue
        if norm.startswith(ALLOWED_VIEW_CREATE):
            body = norm[len("create view store_quarterly_sales as "):]
        elif norm.startswith("select ") or norm.startswith("with "):
            body = norm
        else:
            raise ValueError(f"statement not allowed: {norm[:70]}")
        bad = FORBIDDEN_WORDS.search(body)
        if bad:
            raise ValueError(f"forbidden word '{bad.group(1)}' in: {norm[:70]}")
        kinds.append("create view" if body is not norm else "query")
    if kinds.count("drop view") != 1 or kinds.count("create view") != 1:
        raise ValueError(f"expected exactly one view drop and one view create, got {kinds}")
    return kinds


def assert_scratch_database(conn, expected):
    """Stops unless the connection's current database is exactly the expected *_test database."""
    cur = conn.cursor()
    cur.execute("select database()")
    name = cur.fetchone()[0]
    cur.close()
    name = name.decode("utf-8") if isinstance(name, (bytes, bytearray)) else name
    if name != expected or not str(name).endswith("_test"):
        raise SystemExit(f"Refusing: connected to database {name!r}, expected the scratch database {expected!r}")
    return name


def known_answer_checks(R, n_facts):
    """Hand-designed answers (see the module docstring). R: {"Q1": rows, ...} from SQL or reference."""
    out = []

    def chk(ok, msg):
        out.append((bool(ok), msg))

    q9 = {(r[0], r[1], r[2]): r for r in R["Q9"]}
    chk(("Garden", 2011, 3) not in q9, "Q9: no Garden row for March 2011 (no sales)")
    g4 = q9.get(("Garden", 2011, 4))
    chk(g4 is not None and g4[5] is None and g4[6] is None, "Q9: Garden April 2011 growth NULL (previous month missing)")
    chk(any(r[6] is not None for r in R["Q9"]), "Q9: adjacent months do get a growth value")
    q12 = {(r[0], r[1], r[2]): r for r in R["Q12"]}
    chk(("Birmingham Bullring", 2011, 2) not in q12, "Q12: no Birmingham Bullring row for 2011 Q2")
    b3, b1 = q12.get(("Birmingham Bullring", 2011, 3)), q12.get(("Birmingham Bullring", 2011, 1))
    chk(b3 is not None and b3[5] is None and b3[6] is None, "Q12: Birmingham 2011 Q3 growth NULL (Q2 missing)")
    chk(b1 is not None and b1[6] is not None, "Q12: 2010 Q4 -> 2011 Q1 counts as adjacent (year boundary)")
    q15 = {(r[0], r[1], r[2], r[3]): r for r in R["Q15"]}
    pair = ("Manchester Arndale", "Atlantic Gifts Ltd")
    chk((*pair, 2011, 7) not in q15 and (*pair, 2011, 6) in q15, "Q15: pair has June 2011 but no July 2011")
    aug = q15.get((*pair, 2011, 8))
    chk(aug is not None and aug[5] is None and aug[6] is None, "Q15: pair August 2011 volatility NULL (July missing)")
    top = R["Q16"][0] if R["Q16"] else None
    chk(top is not None and tuple(top[:4]) == ("PR1", "PAIR ITEM A", "PR2", "PAIR ITEM B") and int(top[4]) == 30,
        f"Q16: top pair PR1 + PR2 in 30 distinct carts (repeated PR1 lines not double counted): {top}")
    chk(len(R["Q16"]) == 5, "Q16: exactly 5 pairs")
    sp1 = [r for r in R["Q19"] if r[0] == "SP1"]
    chk(len(sp1) == 1 and str(sp1[0][2]) == "2011-05-02" and D(str(sp1[0][3])) == D("100")
        and D(str(sp1[0][4])) == D("32.5") and D(str(sp1[0][5])) == D("3.08") and int(sp1[0][6]) == 4,
        f"Q19: SP1 spike on 2011-05-02, 100 vs average 32.5 (3.08x, 4 days): {sp1}")
    chk(not [r for r in R["Q19"] if r[0] == "ONE1"], "Q19: product sold on one day only never spikes")
    party = sorted([r for r in R["Q5"] if r[0] == "Party"], key=lambda r: int(r[1]))
    chk([r[2] for r in party] == ["Student", "Engineer", "Teacher", "Executive", "Clerk"],
        f"Q5: Party top 5 exactly, tie at 30 -> Clerk before Healthcare: {[r[2] for r in party]}")
    june = sorted([r for r in R["Q11"] if (int(r[0]), int(r[1]), r[3]) == (2011, 6, "Weekend")], key=lambda r: int(r[4]))
    chk([r[5] for r in june] == ["RK1", "RK2", "RK3", "RK4", "RK5"],
        f"Q11: June 2011 Sunday top 5, tie at 60 -> RK5 before RK6: {[r[5] for r in june]}")
    twin13 = [r for r in R["Q13"] if (r[0], r[1], r[2]) == ("London Bridge", "Northwind Supplies", "TWIN NAME")]
    chk(len(twin13) == 1 and D(str(twin13[0][3])) == D("20"), "Q13: TWIN NAME shown once by name, revenue 12.5 + 7.5 = 20")
    twin17 = sorted([r for r in R["Q17"] if r[0] == "PRODUCT" and r[5] == "TWIN NAME"], key=lambda r: r[4])
    chk([(r[4], D(str(r[6]))) for r in twin17] == [("TW1", D("12.5")), ("TW2", D("7.5"))],
        "Q17: the two TWIN NAME products stay separate (grouped by product_id)")
    chk(all(r[5] is None for r in R["Q17"] if r[0] != "PRODUCT"), "Q17: product name only on product rows")
    chk({r[0] for r in R["Q17"]} == {"PRODUCT", "SUPPLIER SUBTOTAL", "STORE SUBTOTAL", "YEAR TOTAL", "GRAND TOTAL"},
        "Q17: all ROLLUP levels labelled")
    order = [(r[0], int(r[1]), int(r[2])) for r in R["Q20"]]
    chk(order == sorted(order), "Q20: rows ordered by store name, then year and quarter")
    chk({(int(r[1]), int(r[2])) for r in R["Q20"]} == {(2010, 4), (2011, 1), (2011, 2), (2011, 3), (2011, 4)},
        "Q20: quarters 2010 Q4 and 2011 Q1-Q4 present")
    chk(len(R["Q10"]) == 7 and all(len(r) == 5 for r in R["Q10"]), "Q10: one row per age group, no year column")
    chk({(int(r[2]), int(r[3])) for r in R["Q6"]} == {(2011, m) for m in range(7, 13)}, "Q6: latest six months = Jul-Dec 2011")
    chk(sum(int(r[3]) for r in R["Q7"]) == n_facts, "Q7: averages cover every fact row (per transaction)")
    chk({r[0] for r in R["Q1"]} == {"Weekday", "Weekend"}, "coverage: weekday and weekend sales")
    chk(len({(int(r[1]), int(r[2])) for r in R["Q9"]}) == 13, "coverage: all 13 loaded months")
    seasons = [sum(D(str(r[i])) for r in R["Q14"]) for i in range(2, 6)]
    chk(all(s > 0 for s in seasons), "coverage: all four seasons have sales")
    chk({int(r[1]) for r in R["Q17"] if r[1] is not None} == {2010, 2011}, "coverage: both loaded years")
    return out
