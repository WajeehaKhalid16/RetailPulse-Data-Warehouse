"""
time_dimension.py
Builds the Dim_Time attributes from a timestamp (assignment Section 8).
Pure functions only (no database), so the staging loader and the later DW loader
use exactly the same rules.

Grain: one row per hour. time_key = YYYYMMDDHH, e.g. 2010120108 = 1 Dec 2010, 08:00-08:59.
  day_of_week : 1 = Monday ... 7 = Sunday
  day_type    : Weekday (Monday-Friday) / Weekend (Saturday, Sunday)
  season      : Spring Mar-May, Summer Jun-Aug, Fall Sep-Nov, Winter Dec-Feb
  half_year   : H1 January-June, H2 July-December
  quarter     : calendar quarter 1-4
"""

from datetime import datetime, timedelta

MONTH_NAMES = ["January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December"]
DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
SEASON_BY_MONTH = {12: "Winter", 1: "Winter", 2: "Winter", 3: "Spring", 4: "Spring", 5: "Spring",
                   6: "Summer", 7: "Summer", 8: "Summer", 9: "Fall", 10: "Fall", 11: "Fall"}

# Column order of Dim_Time in Create-DW/create_dw.sql
DIM_TIME_COLUMNS = ["time_key", "full_date", "hour", "day_of_month", "month", "month_name", "quarter",
                    "year", "day_of_week", "day_name", "day_type", "season", "half_year"]


def time_key(ts):
    """YYYYMMDDHH as an integer."""
    return ts.year * 1000000 + ts.month * 10000 + ts.day * 100 + ts.hour


def time_parts(ts):
    """All Dim_Time columns for the hour that contains timestamp ts (a datetime)."""
    dow = ts.isoweekday()  # 1 = Monday ... 7 = Sunday
    return {
        "time_key": time_key(ts),
        "full_date": ts.date(),
        "hour": ts.hour,
        "day_of_month": ts.day,
        "month": ts.month,
        "month_name": MONTH_NAMES[ts.month - 1],
        "quarter": (ts.month - 1) // 3 + 1,
        "year": ts.year,
        "day_of_week": dow,
        "day_name": DAY_NAMES[dow - 1],
        "day_type": "Weekend" if dow >= 6 else "Weekday",
        "season": SEASON_BY_MONTH[ts.month],
        "half_year": "H1" if ts.month <= 6 else "H2",
    }


def hours_between(first_day, last_day):
    """Every hour from first_day 00:00 to last_day 23:00 (both dates included), in order."""
    start = datetime(first_day.year, first_day.month, first_day.day)
    end = datetime(last_day.year, last_day.month, last_day.day, 23)
    if end < start:
        raise ValueError("last_day is before first_day")
    current = start
    while current <= end:
        yield current
        current += timedelta(hours=1)


def time_rows(first_day, last_day):
    """Dim_Time rows (tuples in DIM_TIME_COLUMNS order) for the whole calendar range."""
    return [tuple(time_parts(h)[c] for c in DIM_TIME_COLUMNS) for h in hours_between(first_day, last_day)]
