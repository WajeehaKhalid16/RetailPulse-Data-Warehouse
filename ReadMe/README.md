# RetailPulse DW — Near-Real-Time and Periodic Data Warehouse with MESHJOIN

DS3003 & DS3004 Data Warehousing & Business Intelligence — Practical Project, Fall 2026
Wajeeha Khalid (23i-2610)

This project builds a star-schema data warehouse in MySQL for a retail chain. Online sales arrive as a
stream and are loaded in near real time; physical-store sales are extracted once every simulated hour.
Every transaction is enriched with customer and product Master Data by the **MESHJOIN** algorithm
(Python), and then loaded into the warehouse, where 20 OLAP queries analyse it.

---

## 1. Folder structure

```
WajeehaKhalid_23i-2610_Project/
├── Create-DW/
│   └── create_dw.sql             star schema + working tables (drops old copies first)
├── Mesh-Join/                    the Python program
│   ├── main.py                   START HERE: prompts, preparation, threads, commands
│   ├── config.py                 fixed settings (500 / 500 / 1,000, 80 / 10 t/s, 60 s hour)
│   ├── data_cleaning.py          reads and cleans Online Retail.xlsx
│   ├── master_data.py            sales_mode, store, Master Data, online file, 48 groups
│   ├── database.py               MySQL connection, create / verify the schema
│   ├── staging_loader.py         loads Master Data, reference dimensions, periodic staging
│   ├── time_dimension.py         Dim_Time attributes (season, half-year, weekday/weekend ...)
│   ├── stream_buffer.py          stream buffer (1,000), online -> periodic -> recovered priority
│   ├── meshjoin.py               MESHJOIN: hash table H, queue, disk buffer, two passes
│   ├── dw_loader.py              consolidation (revenue) and loading into the star schema
│   ├── online_thread.py          OnlineThread
│   ├── periodic_thread.py        PeriodicThread
│   ├── meshjoin_thread.py        MeshJoinThread (MESHJOIN + load shedding decisions)
│   ├── load_shedding.py          shed_table storage, shedding and recovery rules
│   ├── pipeline.py               starts / stops the three threads, restart checks
│   ├── run_control.py            commands, speeds, status
│   └── requirements.txt
├── Queries-DW/
│   └── olap_queries.sql          Q1 – Q20 (one script)
├── Data/
│   ├── online_sales_stream.csv
│   ├── customer_master_data.csv
│   ├── product_master_data.csv
│   ├── data_source_and_preparation.txt   source, rules, cleaning counts, download date
│   └── cleaning_counts.json, preparation_stats.json
├── Project-Report/               the project report
├── ReadMe/
│   └── README.md                 this file
└── tests/                        automated tests (optional, see section 9)
```

The original `Online Retail.xlsx` is **not** included in the ZIP because of its size. Download it
(section 3) and place it at `Data/raw/Online Retail.xlsx`.

---

## 2. Requirements

| Software | Version used |
|---|---|
| Windows | 10 / 11 (any OS with Python and MySQL works) |
| Python | 3.13 — on Windows start it with `py` |
| MySQL Community Server | 8.0 (8.0.40 used; MySQL 8 is required for window functions, CTEs, ROLLUP + GROUPING) |
| Python packages | pandas, openpyxl, mysql-connector-python (pytest only for the tests) |

Install the Python packages (run in the project folder):

```powershell
py -m pip install -r Mesh-Join/requirements.txt
```

---

## 3. Dataset

Chen, D., Sain, S. L., and Guo, K. *Online Retail*. UCI Machine Learning Repository.
https://archive.ics.uci.edu/dataset/352/online+retail
Downloaded on: **[TO BE FILLED BY STUDENT: actual download date]**

1. Download `Online Retail.xlsx` from the address above.
2. Create the folder `Data/raw/` and put the file there: `Data/raw/Online Retail.xlsx`.

The cleaning counts and rules are listed in `Data/data_source_and_preparation.txt`.

---

## 4. Create the database (star schema + working tables)

**Option A — with the helper (recommended).** It shows what already exists and asks you to type
`YES` before dropping anything:

```powershell
py Mesh-Join/database.py create
py Mesh-Join/database.py verify
```

**Option B — with the MySQL client:**

```powershell
mysql -u root -p < Create-DW/create_dw.sql
```

The script creates the database `retail_dw`, drops any old copy of the view `STORE_QUARTERLY_SALES`
and of all project tables, and creates:

* Star schema: `Fact_Sales`, `Dim_Customer`, `Dim_Product`, `Dim_Supplier`, `Dim_Store`, `Dim_Time`
  (surrogate primary keys, foreign keys from the fact to every dimension).
* Working tables: `customer_master_data`, `product_master_data`, `periodic_sales_data` (staging,
  with `release_hour` and `released`), `shed_table`.

To use a database name other than `retail_dw`, change the two lines in STEP 0 of `create_dw.sql`.

---

## 5. Prepare the data and load the staging tables

`main.py` (section 6) does all of this automatically every time it starts (Section 9 step 2 of the
assignment): it reads and cleans the Excel file, prepares the Master Data, the online file and the 48
periodic groups, compares them with the files in `Data/`, verifies the schema and loads the Master
Data, `Dim_Store`, `Dim_Supplier`, `Dim_Time` and `periodic_sales_data`. Existing identical data is
reused; nothing that differs is overwritten without asking you to type `YES`.

The steps can also be run on their own:

```powershell
# write the three CSV files into Data/ (first time only)
py Mesh-Join/master_data.py "Data/raw/Online Retail.xlsx" Data

# load Master Data, reference dimensions and the 48 periodic groups, then check them
py Mesh-Join/staging_loader.py load
py Mesh-Join/staging_loader.py verify
```

---

## 6. Run the program

```powershell
py Mesh-Join/main.py
```

Optional settings (defaults shown):

```powershell
py Mesh-Join/main.py --peak 80 --non-peak 10 --hour-seconds 60 --mode peak
```

| Option | Meaning |
|---|---|
| `--peak` | peak arrival speed, transactions per second (default 80) |
| `--non-peak` | non-peak arrival speed, transactions per second (default 10) |
| `--hour-seconds` | real seconds in one simulated hour (default **60**: one periodic group every 60 s) |
| `--mode` | arrival mode at start: `peak` or `non-peak` |

### Prompts at start-up

Values in `[brackets]` are defaults: press **Enter** to accept them. Do **not** type the brackets.

| Prompt | What to enter |
|---|---|
| `MySQL host [localhost]` | Enter |
| `MySQL port [3306]` | Enter |
| `Database name [retail_dw]` | Enter for the project database (type another name only if you created one) |
| `MySQL user name [root]` | Enter, or your MySQL user |
| `MySQL password (hidden)` | your password — it is never shown, printed or saved |
| `Path of the online file (online_sales_stream.csv) [...]` | Enter |
| `Path of the source file (Online Retail.xlsx) [...]` | Enter |

The program then prints the cleaning counts and the preparation results, followed by the run settings
**before** the threads start: stream arrival mode, peak and non-peak speed, seconds per simulated hour
and the stream-buffer limit (1,000).

### What runs

* **OnlineThread** reads `online_sales_stream.csv` line by line and puts each transaction into the
  stream buffer at the current speed.
* **PeriodicThread** extracts periodic group 0 at start and one further group every simulated hour
  from `periodic_sales_data` (each group exactly once, marked `released`).
* **MeshJoinThread** runs MESHJOIN (500-transaction chunks, 500-tuple Master Data partitions),
  sheds periodic transactions to `shed_table` in peak mode when the buffer is full, recovers them in
  non-peak mode, and loads every enriched transaction into `Fact_Sales`.

**Load used:** by default, Live (online) results are inserted **directly into `Fact_Sales`**.

### Section 16 bonus: `--live-cache`

```powershell
py Mesh-Join/main.py --live-cache
```

With `--live-cache` (and only then):

* **Live (online) transactions** are joined by MESHJOIN and then written into the database cache table
  **`Live_Cache`** (same columns and surrogate keys as `Fact_Sales`) instead of `Fact_Sales`.
* During **non-peak** mode, MeshJoinThread copies the cached rows into `Fact_Sales`, 500 rows per database
  transaction, and deletes exactly the copied rows in the same transaction. It keeps doing this until the cache
  is empty, even when no new transactions arrive.
* **Periodic transactions never use the cache**: they still load directly into `Fact_Sales` after their group
  is released and joined.
* Nothing is copied in peak mode or during `quit`; rows still in `Live_Cache` stay in MySQL and are copied in the
  next non-peak period (also after a restart). `status` shows the facts in `Fact_Sales`, the Live rows waiting
  in `Live_Cache`, the periodic rows not yet released and the shed rows waiting for recovery. `RUN COMPLETED` is
  printed only when `Live_Cache` is empty.
* `Live_Cache` is created by `create_dw.sql`. For a database created before the bonus, the program offers to
  create **only** that table; you must type the database name to confirm.

---

## 7. Commands while the program runs

Type a command and press Enter.

| Command | Effect |
|---|---|
| `online` | online form only; periodic groups are not extracted |
| `periodic` | periodic groups only; the online stream reader is paused |
| `both` | both forms; online transactions are taken first |
| `peak` | fast speed; shedding periodic transactions to disk is allowed |
| `non-peak` | slow speed; processing shed transactions is allowed |
| `status` | mode, speed, stream-buffer count, transactions in H, transactions still on the shed disk |
| `quit` | stops the threads, finishes the accepted transactions, loads them and closes the program |
| `speed <peak\|non-peak> <t/s>` | (extra) changes a speed value while running, e.g. `speed peak 120` |

Priority: online transactions first, then periodic, then recovered (shed) transactions.

**To load everything:** let all 48 groups be released and the online file finish, then type `non-peak`
so that every shed transaction is recovered. The program prints *"All online and periodic transactions
have been loaded and no shed rows remain"*; then type `quit`.

**Stopping early is safe:** after `quit`, start the program again with the same answers. Already loaded
online lines are skipped, released periodic rows that were not loaded are offered again, and shed rows
stay on disk until they are recovered in non-peak mode. No transaction is loaded twice.

---

## 8. Run the OLAP queries (Q1 – Q20)

After the data has been loaded:

```powershell
mysql -u root -p retail_dw < Queries-DW/olap_queries.sql
```

or open `Queries-DW/olap_queries.sql` in MySQL Workbench and execute it (each query can also be run on
its own). Notes:

* Every query uses the revenue stored on `Fact_Sales`.
* Q20 creates the view `STORE_QUARTERLY_SALES` (MySQL has no materialized views, so a normal view is
  used) and then reads it ordered by store name and quarter.
* The comments in the script name the loaded dates (1 Dec 2010 – 9 Dec 2011) and explain the
  interpretations used.

---

## 9. Automated tests (optional)

```powershell
py -m pip install pytest
py -m pytest tests -q
```

The unit tests need no database. Scripts named `tests/integration_*.py` and `tests/run_queries_*.py`
test against MySQL; they write only to separate databases whose names end in `_test` and open
`retail_dw` read-only.

---

## 10. Known limitations

* Each start re-reads and cleans the Excel file (about one minute) before the threads start.
* The amount of periodic data that is shed depends on timing (a group of about 2,300–2,700
  transactions arrives at once into a 1,000-transaction buffer in peak mode).
* `create_dw.sql` names the database `retail_dw`; for another name edit STEP 0.
* The program starts in peak mode by default; shed transactions are only recovered after `non-peak`.
