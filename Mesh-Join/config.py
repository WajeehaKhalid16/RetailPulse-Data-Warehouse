"""
config.py
Fixed settings (assignment Section 12) and the official value lists (Section 5.4).
Every student uses the same settings; do not change them.
"""

# ---- Fixed settings (Section 12) ----
PARTITION_SIZE = 500          # Master Data tuples per partition (= disk buffer size)
CHUNK_SIZE = 500              # stream chunk w taken into H on each iteration
STREAM_BUFFER_LIMIT = 1000    # stream buffer capacity (transactions)
PEAK_SPEED = 80               # transactions per second
NON_PEAK_SPEED = 10           # transactions per second
SIMULATED_HOUR_SECONDS = 60   # one simulated hour
PERIODIC_GROUPS = 48          # periodic groups after sorting by event_time

# ---- Sales mode (Section 5.4.1) ----
ONLINE = "Online"
PERIODIC = "Periodic"
ONLINE_REMAINDERS = range(0, 7)   # 0..6 -> Online, 7..9 -> Periodic

# ---- processing_mode values (technical decision A-04) ----
PROCESSING_NEAR_REAL_TIME = "NEAR_REAL_TIME"
PROCESSING_PERIODIC = "PERIODIC"

# ---- Stores (Section 5.4.2) -- kept in memory, enriched outside MESHJOIN ----
STORES = {
    1: ("Online", "Web"),
    2: ("London Bridge", "London"),
    3: ("Manchester Arndale", "Manchester"),
    4: ("Birmingham Bullring", "Birmingham"),
    5: ("Edinburgh Princes", "Edinburgh"),
}

# ---- Customer attribute lists (Section 5.4.3); index 0 = first value ----
GENDERS = ["Male", "Female"]
AGE_GROUPS = ["0-17", "18-25", "26-35", "36-45", "46-50", "51-55", "55+"]
OCCUPATIONS = ["Student", "Engineer", "Teacher", "Executive", "Clerk",
               "Healthcare", "Retail", "Homemaker", "Artist", "Other"]
CITY_CATEGORIES = ["A", "B", "C"]
STAY_YEARS = ["0", "1", "2", "3", "4+"]
MARITAL_STATUSES = ["Single", "Married"]

# ---- Product attribute lists (Section 5.4.3) ----
PRODUCT_CATEGORIES = ["Home Decor", "Kitchen", "Stationery", "Toys", "Seasonal Gifts",
                      "Bags", "Jewelry", "Garden", "Party", "Other"]
SUPPLIERS = [
    ("SUP01", "Northwind Supplies"),
    ("SUP02", "Atlantic Gifts Ltd"),
    ("SUP03", "Midlands Wholesale"),
    ("SUP04", "Celtic Craft Co"),
    ("SUP05", "EuroPack Partners"),
]
UNKNOWN_PRODUCT_NAME = "UNKNOWN"

# ---- Column order of the working files (Section 5.4.3) ----
ONLINE_FILE_COLUMNS = ["transaction_id", "customer_id", "product_id", "quantity",
                       "unit_price", "event_time", "sales_mode"]
CUSTOMER_MD_COLUMNS = ["customer_id", "gender", "age_group", "occupation", "city_category",
                       "stay_in_current_city_years", "marital_status"]
PRODUCT_MD_COLUMNS = ["product_id", "product_name", "product_category", "supplier_id", "supplier_name"]

EVENT_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
