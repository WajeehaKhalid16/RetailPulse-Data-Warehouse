"""
load_shedding.py
Load shedding and recovery (assignment Sections 4.3, 5.4.3 and 12). The DECISIONS are made by
MeshJoinThread (Section 4.4: "MeshJoinThread implements MESHJOIN and the load shedding modules");
this module holds the rules and the shed_table storage.

Rules (decisions A-06, D1, D7):
  * Only periodic transactions are ever shed; online transactions are never shed.
  * Shed only in peak mode, and only when the stream buffer is full (MESHJOIN "already running at
    full capacity", Figure 1). Never while the program is draining for quit.
  * A shed record is written to shed_table (and committed) BEFORE it is dropped from memory.
  * Recovery only in non-peak mode, not in online-only mode, not while a periodic group is still
    being admitted, and not while draining. Oldest shed rows first (shed_id order).
  * A recovered record keeps sales_mode = Periodic and processing_mode = PERIODIC.
  * A shed row is marked recovered = 1 only AFTER its fact has been committed (decision D6), so a
    crash in between can never lose it: at the next start it is still recovered = 0.

Restart checks (decision D6), all idempotent thanks to the unique source_record_id:
  * online lines already in Fact_Sales are skipped by OnlineThread;
  * shed rows whose fact exists but whose flag is still 0 are marked recovered;
  * shed rows marked recovered without a fact are set back to 0 (to be recovered again);
  * released periodic rows that are neither in Fact_Sales nor in shed_table (they were in memory
    when the program stopped) are offered again.
"""

from datetime import datetime
from decimal import Decimal

import config as cfg
from meshjoin import SalesRecord

SHED_RECORD_COLUMNS = ["source_record_id", "transaction_id", "customer_id", "product_id", "quantity",
                       "unit_price", "event_time", "sales_mode", "processing_mode"]
STAGING_COLUMNS = ["staging_id", "transaction_id", "customer_id", "product_id", "quantity", "unit_price", "event_time"]
IN_LIST_SIZE = 1000


# ------------------------------------------------------------------ rules (no database)
def should_shed(speed_mode, buffer_full, draining=False):
    return speed_mode == "peak" and buffer_full and not draining


def may_recover(recovery_allowed, periodic_waiting, draining=False):
    return recovery_allowed and not periodic_waiting and not draining


def check_sheddable(record):
    if record.sales_mode != cfg.PERIODIC or record.processing_mode != cfg.PROCESSING_PERIODIC \
            or not record.source_record_id.startswith("PE-"):
        raise ValueError(f"{record.source_record_id}: only periodic transactions may be shed")


def _text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


def record_from_shed_row(row):
    """SalesRecord from a shed_table row; sales_mode and processing_mode are taken unchanged."""
    v = {k: _text(row[k]) for k in SHED_RECORD_COLUMNS}
    event_time = v["event_time"] if isinstance(v["event_time"], datetime) else \
        datetime.strptime(str(v["event_time"]), cfg.EVENT_TIME_FORMAT)
    return SalesRecord(v["source_record_id"], v["transaction_id"], v["customer_id"], v["product_id"],
                       int(v["quantity"]), Decimal(str(v["unit_price"])), event_time,
                       v["sales_mode"], v["processing_mode"])


# ------------------------------------------------------------------ shed_table storage (MySQL)
class MySQLShedStore:
    """shed_table access for MeshJoinThread (its own connection). All values are %s parameters."""

    def __init__(self, conn, include_cache=False):
        self.conn = conn
        self.include_cache = include_cache   # Section 16 bonus: online ids waiting in Live_Cache count as loaded

    def _all(self, sql, params=()):
        cur = self.conn.cursor()
        try:
            cur.execute(sql, params)
            return [tuple(_text(v) for v in r) for r in cur.fetchall()]
        finally:
            cur.close()

    def _write(self, sql, params=(), many=False):
        cur = self.conn.cursor()
        try:
            (cur.executemany if many else cur.execute)(sql, params)
            n = cur.rowcount
            self.conn.commit()
            return n
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def shed(self, records, shed_mode):
        """Persist records to shed_table in one transaction. Raises (nothing written) on any error."""
        records = list(records)
        for r in records:
            check_sheddable(r)
        if not records:
            return 0
        self.conn.rollback()
        cols = SHED_RECORD_COLUMNS + ["shed_time", "shed_mode", "recovered"]
        sql = (f"INSERT INTO shed_table ({', '.join(cols)}) VALUES "
               f"({', '.join(['%s'] * len(SHED_RECORD_COLUMNS))}, NOW(3), %s, 0)")
        rows = [tuple(getattr(r, c) for c in SHED_RECORD_COLUMNS) + (shed_mode,) for r in records]
        self._write(sql, rows, many=True)
        return len(records)

    def fetch_unrecovered(self, after_shed_id, limit):
        """Oldest shed rows not yet recovered, with shed_id greater than after_shed_id."""
        self.conn.rollback()
        rows = self._all(f"SELECT shed_id, {', '.join(SHED_RECORD_COLUMNS)} FROM shed_table "
                         f"WHERE recovered = 0 AND shed_id > %s ORDER BY shed_id LIMIT %s", (after_shed_id, limit))
        return [(r[0], record_from_shed_row(dict(zip(SHED_RECORD_COLUMNS, r[1:])))) for r in rows]

    def mark_recovered(self, source_ids):
        """Called only after the facts of these records were committed."""
        n = 0
        ids = list(source_ids)
        for i in range(0, len(ids), IN_LIST_SIZE):
            part = ids[i:i + IN_LIST_SIZE]
            n += self._write("UPDATE shed_table SET recovered = 1, recovered_time = NOW(3) "
                             f"WHERE recovered = 0 AND source_record_id IN ({', '.join(['%s'] * len(part))})", part)
        return n

    def pending_count(self):
        self.conn.rollback()
        return self._all("SELECT COUNT(*) FROM shed_table WHERE recovered = 0")[0][0]

    def totals(self):
        self.conn.rollback()
        out = {"shed_peak": 0, "shed_non_peak": 0, "recovered": 0}
        for mode, n, rec in self._all("SELECT shed_mode, COUNT(*), COALESCE(SUM(recovered), 0) "
                                      "FROM shed_table GROUP BY shed_mode"):
            out["shed_peak" if mode == "peak" else "shed_non_peak"] += int(n)
            out["recovered"] += int(rec)
        return out

    # ------------------------------------------------------------ restart checks (decision D6)
    def loaded_online_ids(self):
        self.conn.rollback()
        ids = {r[0] for r in self._all("SELECT source_record_id FROM Fact_Sales WHERE source_record_id LIKE 'ON-%'")}
        if self.include_cache:
            ids |= {r[0] for r in self._all("SELECT source_record_id FROM Live_Cache WHERE source_record_id LIKE 'ON-%'")}
        return ids

    def resync_flags(self):
        marked = self._write("UPDATE shed_table s JOIN Fact_Sales f ON f.source_record_id = s.source_record_id "
                             "SET s.recovered = 1, s.recovered_time = NOW(3) WHERE s.recovered = 0")
        reset = self._write("UPDATE shed_table s LEFT JOIN Fact_Sales f ON f.source_record_id = s.source_record_id "
                            "SET s.recovered = 0, s.recovered_time = NULL WHERE s.recovered = 1 AND f.sales_key IS NULL")
        return marked, reset

    def orphan_released_rows(self):
        """Released periodic staging rows that reached neither Fact_Sales nor shed_table."""
        self.conn.rollback()
        rows = self._all(
            f"SELECT {', '.join('p.' + c for c in STAGING_COLUMNS)} FROM periodic_sales_data p "
            "WHERE p.released = 1 "
            "AND NOT EXISTS (SELECT 1 FROM Fact_Sales f WHERE f.source_record_id = CONCAT('PE-', p.staging_id)) "
            "AND NOT EXISTS (SELECT 1 FROM shed_table s WHERE s.source_record_id = CONCAT('PE-', p.staging_id)) "
            "ORDER BY p.staging_id")
        return [dict(zip(STAGING_COLUMNS, r)) for r in rows]
