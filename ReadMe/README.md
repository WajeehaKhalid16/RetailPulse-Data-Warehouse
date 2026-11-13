# RetailPulse DW: Near-Real-Time and Periodic Data Warehouse with MESHJOIN

**DS3003 & DS3004 Data Warehousing & Business Intelligence**  
Practical Project, Fall 2026  
**Student:** Wajeeha Khalid (23i-2610)

## Project Overview

RetailPulse DW is a retail data warehouse system developed using Python and MySQL. It processes two types of sales transactions: online sales, which arrive continuously as a stream, and physical-store sales, which are extracted periodically.

The system uses the MESHJOIN algorithm to combine incoming transactions with customer and product Master Data before loading them into a MySQL star-schema data warehouse.

It also implements online transaction prioritization, periodic load shedding, recovery of shed transactions, and OLAP analysis through 20 analytical queries.

A separate monitoring dashboard provides visual information about warehouse performance, pipeline activity, load shedding, warehouse contents, and business analytics.

---

## 1. Project Folder Structure

The main project directory is organized as follows:

```text
WajeehaKhalid_23i-2610_Project/
│
├── Create-DW/
│   └── create_dw.sql
│
├── Mesh-Join/
│   ├── main.py
│   ├── config.py
│   ├── data_cleaning.py
│   ├── master_data.py
│   ├── database.py
│   ├── staging_loader.py
│   ├── time_dimension.py
│   ├── stream_buffer.py
│   ├── meshjoin.py
│   ├── dw_loader.py
│   ├── online_thread.py
│   ├── periodic_thread.py
│   ├── meshjoin_thread.py
│   ├── load_shedding.py
│   ├── pipeline.py
│   ├── run_control.py
│   └── requirements.txt
│
├── Queries-DW/
│   └── olap_queries.sql
│
├── Data/
│   ├── online_sales_stream.csv
│   ├── customer_master_data.csv
│   ├── product_master_data.csv
│   ├── data_source_and_preparation.txt
│   ├── cleaning_counts.json
│   └── preparation_stats.json
│
├── Project-Report/
│   └── Project report files
│
├── ReadMe/
│   └── README.md
│
├── tests/
│   └── Automated test files
│
└── dashboard/
    ├── backend/
    ├── frontend/
    └── demo/
```

The original `Online Retail.xlsx` dataset is not included in the project ZIP because of its size. It must be downloaded separately and placed inside:

```text
Data/raw/Online Retail.xlsx
```

The dashboard directory contains the monitoring application, including its backend, frontend, and separate demo database setup and execution scripts.

---

## 2. Requirements

The project was developed and tested using the following technologies:

| Software / Technology | Version / Details |
|---|---|
| Operating System | Windows 10 / 11 |
| Python | Python 3.13 |
| MySQL Community Server | MySQL 8.0 |
| Frontend | React and Vite |
| Backend | Python FastAPI |
| Charts | Recharts |
| Database Connector | mysql-connector-python |
| Data Processing | pandas |
| Excel Reader | openpyxl |
| Testing | pytest |

MySQL 8.0 is required for the SQL features used in the warehouse and analytical queries, including Common Table Expressions, window functions, ROLLUP, and GROUPING.

### Install Python dependencies

Open PowerShell in the main project directory and run:

```powershell
py -m pip install -r Mesh-Join/requirements.txt
```

For running the automated tests, install pytest:

```powershell
py -m pip install pytest
```

---

## 3. Dataset

The project uses the Online Retail dataset from the UCI Machine Learning Repository.

**Dataset Reference:**

Chen, D., Sain, S. L., and Guo, K. *Online Retail*. UCI Machine Learning Repository.

https://archive.ics.uci.edu/dataset/352/online+retail

The original dataset contains 541,909 transaction records from a UK-based online retail business.

### Dataset setup

1. Download `Online Retail.xlsx` from the UCI repository.
2. Create a folder named `raw` inside the `Data` directory.
3. Place the downloaded Excel file inside that folder.

The expected location is:

```text
Data/raw/Online Retail.xlsx
```

The program reads this file during its data preparation stage.

---

## 4. Database Creation

The project uses a MySQL star-schema data warehouse supported by working and staging tables.

There are two ways to create the database.

### Option A: Using the Python helper

From the main project directory, run:

```powershell
py Mesh-Join/database.py create
```

The helper checks the database and asks for confirmation before performing destructive schema creation.

To verify the database schema:

```powershell
py Mesh-Join/database.py verify
```

### Option B: Using the MySQL command-line client

```powershell
mysql -u root -p < Create-DW/create_dw.sql
```

The SQL script creates the project database named:

```text
retail_dw
```

It drops existing project tables and the project view before recreating the schema.

**Important:** The schema creation script is destructive. Running it against an existing project database can delete its tables and data. Do not run it against a database containing data that you need to preserve.

To use a different database name, update the database name in STEP 0 of `Create-DW/create_dw.sql` and ensure the application uses the same database name.

### Star schema

The warehouse contains the following fact and dimension tables:

| Table | Purpose |
|---|---|
| Fact_Sales | Stores the sales transactions and measures |
| Dim_Customer | Stores customer information |
| Dim_Product | Stores product information |
| Dim_Supplier | Stores supplier information |
| Dim_Store | Stores physical and online store information |
| Dim_Time | Stores date and time attributes |

The fact table uses surrogate dimension keys and foreign keys to connect each sales record with its corresponding customer, product, supplier, store, and time dimensions.

### Supporting tables

The database also uses supporting tables:

| Table | Purpose |
|---|---|
| customer_master_data | Stores customer Master Data used during joining |
| product_master_data | Stores product Master Data used during joining |
| periodic_sales_data | Stores periodic transactions before release |
| shed_table | Stores periodic transactions temporarily removed through load shedding |
| Live_Cache | Optional cache used by the bonus implementation |

The `Live_Cache` table supports the optional Live_Cache functionality described in Section 7.

---

## 5. Data Preparation and Staging

The main program performs data preparation automatically when it starts.

The preparation process includes:

1. Reading the original Excel dataset.
2. Cleaning invalid and incomplete transaction records.
3. Generating customer and product Master Data.
4. Assigning transactions to online or periodic sales.
5. Assigning periodic transactions to physical stores.
6. Generating the online sales stream file.
7. Dividing periodic transactions into 48 groups.
8. Comparing generated files with existing prepared files.
9. Loading Master Data and reference dimensions into MySQL.
10. Loading periodic transactions into the staging table.

The program checks existing prepared files and database contents before loading. If existing data differs, it requests confirmation rather than silently overwriting it.

### Data cleaning

The original dataset contains 541,909 records.

The cleaning process removes records with invalid quantities, invalid unit prices, or missing customer identifiers.

| Cleaning condition | Records removed |
|---|---:|
| Quantity less than or equal to zero | 10,624 |
| Unit price less than or equal to zero | 1,181 |
| Missing CustomerID | 132,220 |
| Additional cancellation records removed | 0 |
| **Final cleaned records** | **397,884** |

Cancellation records are already covered by the invalid-quantity removal rule, so no additional records are removed separately for cancellations.

The final cleaned dataset contains **397,884 transaction records**.

### Sales distribution

Transactions are deterministically assigned to online or periodic sales using an MD5-based calculation.

The distribution is approximately 70% online and 30% periodic.

| Sales type | Transactions | Percentage |
|---|---:|---:|
| Online | 278,740 | 70.06% |
| Periodic | 119,144 | 29.94% |
| **Total** | **397,884** | **100%** |

The online transactions are stored in `online_sales_stream.csv`.

Periodic transactions are stored in `periodic_sales_data` and organized into 48 groups.

### Store assignment

Online transactions are assigned to the online store, while periodic transactions are distributed among four physical stores.

| Store ID | Store |
|---|---|
| 1 | Online Store |
| 2 | London Bridge |
| 3 | Manchester Arndale |
| 4 | Birmingham Bullring |
| 5 | Edinburgh Princes |

The generated customer and product Master Data are stored in:

- `customer_master_data.csv`
- `product_master_data.csv`

The preparation process also generates:

- `cleaning_counts.json`
- `preparation_stats.json`
- `data_source_and_preparation.txt`

These files document the cleaning and data preparation results.

### Run data preparation separately

If required, the preparation process can be executed independently:

```powershell
py Mesh-Join/master_data.py "Data/raw/Online Retail.xlsx" Data
```

To load the prepared Master Data and periodic transactions:

```powershell
py Mesh-Join/staging_loader.py load
```

To verify the staging data:

```powershell
py Mesh-Join/staging_loader.py verify
```

Normally, these preparation and staging steps are handled automatically by `main.py`.

---

## 6. Running the MESHJOIN Pipeline

The main entry point of the application is:

```text
Mesh-Join/main.py
```

Run the program from the main project directory:

```powershell
py Mesh-Join/main.py
```

### Default configuration

The system uses the following default settings:

| Parameter | Default value |
|---|---:|
| Stream buffer capacity | 1,000 transactions |
| Stream chunk size | 500 transactions |
| Master Data page size | 500 tuples |
| Peak arrival rate | 80 transactions/second |
| Non-peak arrival rate | 10 transactions/second |
| Simulated hour duration | 60 seconds |
| Periodic groups | 48 |

Optional settings can be passed through command-line arguments:

```powershell
py Mesh-Join/main.py --peak 80 --non-peak 10 --hour-seconds 60 --mode peak
```

| Argument | Description |
|---|---|
| `--peak` | Peak transaction arrival speed |
| `--non-peak` | Non-peak transaction arrival speed |
| `--hour-seconds` | Real seconds representing one simulated hour |
| `--mode` | Initial arrival mode: `peak` or `non-peak` |

### Database and file prompts

At startup, the program requests the MySQL connection details and input file paths.

| Prompt | Default / Expected input |
|---|---|
| MySQL host | localhost |
| MySQL port | 3306 |
| Database name | retail_dw |
| MySQL user name | root |
| MySQL password | Your MySQL password |
| Online file path | online_sales_stream.csv |
| Source file path | Online Retail.xlsx |

Press Enter to accept the displayed defaults where appropriate.

The password is entered as a hidden input and is not displayed in the terminal.

The program displays the cleaning results, data preparation information, and pipeline configuration before starting the processing threads.

### Pipeline threads

The application uses three main threads.

**1. OnlineThread**

- Reads `online_sales_stream.csv` line by line.
- Sends online transactions into the stream buffer.
- Follows the currently configured transaction arrival rate.
- Online transactions receive the highest processing priority.

**2. PeriodicThread**

- Extracts periodic sales groups from `periodic_sales_data`.
- Releases the first group at the beginning of processing.
- Releases subsequent groups according to the simulated-hour schedule.
- Marks released groups so they are not extracted repeatedly.

**3. MeshJoinThread**

- Executes the MESHJOIN algorithm.
- Combines incoming transactions with customer and product Master Data.
- Uses a stream chunk size of 500 and Master Data pages of 500 tuples.
- Handles transaction prioritization and periodic load shedding.
- Loads successfully enriched transactions into the warehouse.

### MESHJOIN implementation

The MESHJOIN implementation uses:

- A stream buffer to hold incoming transactions.
- A hash table H to support Master Data matching.
- A queue to manage transactions during the joining process.
- Disk buffers to read Master Data partitions sequentially.
- Repeated Master Data passes to complete the join.

The algorithm joins transactions with customer and product Master Data before they are loaded into `Fact_Sales`.

---

## 7. Load Shedding and Recovery

The system implements load shedding to manage situations where the incoming transaction rate exceeds the available processing capacity.

The stream buffer has a capacity of 1,000 transactions.

During peak mode, the system gives priority to online transactions. When the buffer becomes full, lower-priority periodic transactions can be moved into `shed_table`.

### Load shedding rules

- Online transactions are prioritized.
- Periodic transactions are eligible for shedding.
- Online transactions are not intentionally discarded through the shedding mechanism.
- Shed periodic transactions are stored in `shed_table`.
- Shed transactions remain stored until they can be recovered.

### Recovery

During non-peak mode, the system processes shed transactions and attempts to load them into the warehouse.

A shed transaction is marked as recovered only after its successful fact-table insertion.

This ensures that transactions are not incorrectly marked as recovered before they have been loaded.

The `status` command provides information about pending shed transactions and recovery progress.

### Changing processing mode

Use:

```text
peak
```

to switch to peak processing mode.

Use:

```text
non-peak
```

to switch to non-peak processing mode and allow recovery of shed transactions.

---

## 8. Optional Live_Cache Bonus Feature

The project also includes an optional Live_Cache implementation.

The normal execution mode loads enriched online transactions directly into `Fact_Sales`.

The optional cache mode can be enabled using:

```powershell
py Mesh-Join/main.py --live-cache
```

### How Live_Cache works

When `--live-cache` is enabled:

1. Online transactions are processed through MESHJOIN.
2. Enriched online transactions are inserted into `Live_Cache` instead of directly into `Fact_Sales`.
3. During non-peak mode, cached transactions are transferred into `Fact_Sales`.
4. The transfer takes place in batches of 500 rows per database transaction.
5. Successfully copied rows are deleted from the cache in the same database transaction.

Periodic transactions do not use the cache. They continue to be loaded directly into `Fact_Sales` after processing.

### Additional behaviour

- Cached online transactions are not flushed during peak mode.
- Cached rows remaining after `quit` stay in the database.
- They can be transferred during a later non-peak period, including after restarting the application.
- The cache is processed until it becomes empty, even if no new transactions arrive.
- The `status` command reports the number of rows waiting in `Live_Cache`.
- `RUN COMPLETED` is printed only after the cache becomes empty.

The cache table is included in the database schema. For an older database that does not contain it, the application offers to create the missing table after confirmation.

---

## 9. Runtime Commands

The following commands can be entered while the program is running.

| Command | Function |
|---|---|
| `online` | Processes online transactions only |
| `periodic` | Processes periodic transactions only |
| `both` | Enables both online and periodic processing |
| `peak` | Switches to peak processing mode |
| `non-peak` | Switches to non-peak processing mode and permits recovery |
| `status` | Displays pipeline status and processing information |
| `quit` | Stops the threads, completes accepted work, and closes the program |
| `speed <peak\|non-peak> <t/s>` | Changes a processing speed while running |

Example:

```text
speed peak 120
```

This changes the peak arrival speed to 120 transactions per second.

### Processing priority

The processing priority is:

1. Online transactions
2. Periodic transactions
3. Recovered shed transactions

### Completing the full processing run

To process the complete dataset:

1. Allow the online stream to finish.
2. Allow all 48 periodic groups to be released.
3. Switch to non-peak mode so pending shed transactions can be recovered.
4. Use `status` to monitor progress.
5. Wait until all online and periodic transactions have been loaded and no shed rows remain.
6. Enter `quit`.

### Restarting after stopping early

The program supports restarting after an interrupted run.

- Previously loaded online records are skipped.
- Periodic records that were released but not loaded can be processed again.
- Shed records remain stored until successfully recovered.
- The loading process uses source record identifiers to prevent duplicate fact insertion.

This supports safe continuation without intentionally loading the same source transaction more than once.

---

## 10. Running the OLAP Queries

The project contains 20 OLAP queries in:

```text
Queries-DW/olap_queries.sql
```

After loading the warehouse, execute the script using MySQL:

```powershell
mysql -u root -p retail_dw < Queries-DW/olap_queries.sql
```

Alternatively, open the SQL file in MySQL Workbench and execute the queries individually or as a complete script.

### Query analysis

The 20 queries cover different analytical operations, including:

- Sales analysis
- Revenue analysis
- Customer analysis
- Product performance
- Supplier analysis
- Store performance
- Time-based analysis
- Aggregation and grouping
- Ranking and comparisons
- Business intelligence reporting

The queries use the fact and dimension tables in the star schema.

### Revenue calculation

Revenue is calculated using:

```text
Revenue = Quantity × Unit Price
```

The warehouse stores the calculated revenue in the fact table and uses it for analytical queries.

### Q20 view

Q20 creates a view named:

```text
STORE_QUARTERLY_SALES
```

MySQL does not provide native materialized views, so the project uses a normal SQL view for this requirement.

The view provides store-level quarterly sales information.

---

## 11. Monitoring Dashboard

RetailPulse includes a web-based monitoring dashboard developed using React, Vite, FastAPI, and Recharts.

The dashboard provides a visual interface for monitoring the data warehouse and understanding the results of pipeline execution.

### Dashboard pages

The dashboard contains five main pages.

**1. Overview**

Displays the main warehouse KPIs and business information, including:

- Total sales and revenue
- Transaction statistics
- Revenue charts
- Store performance
- Top-performing products
- Warehouse health information

**2. Live Pipeline**

Displays the pipeline's processing status, including:

- Online and periodic processing
- MESHJOIN iterations
- Stream buffer usage
- Released periodic transactions
- Transactions processed
- Current database information

**3. Load Shedding**

Provides information about load shedding and recovery, including:

- Shed transaction count
- Recovered transaction count
- Pending recovery count
- Peak and non-peak activity
- Load shedding charts and activity information

**4. Data Warehouse**

Displays information about the warehouse structure and loaded data, including:

- Fact table records
- Dimension table records
- Dimension relationships
- Foreign key status
- Data integrity information

**5. Business Analytics**

Provides access to the analytical results of the project, including the 20 OLAP queries and their execution status.

### Dashboard architecture

The dashboard uses:

- React and Vite for the frontend.
- FastAPI for the backend.
- MySQL for retrieving warehouse information.
- Recharts for data visualizations.

The backend uses read-only database access for dashboard queries. It does not directly control or modify the main processing pipeline.

### Running the dashboard

The dashboard frontend and backend are started separately.

**Step 1: Start the backend**

From the main project directory:

```powershell
py dashboard/backend/run_api.py --database retail_dw_dashboard_demo --verify-protected
```

Enter the MySQL connection details when prompted.

The backend connects to the specified dashboard database and provides the API used by the frontend.

**Step 2: Start the frontend**

Open another PowerShell terminal and navigate to:

```powershell
cd dashboard/frontend
```

Install frontend dependencies if this is the first run:

```powershell
npm install
```

Start the development server:

```powershell
npm run dev
```

Open the local dashboard address:

```text
http://localhost:5173
```

The frontend communicates with the FastAPI backend running on port 8000.

### Dashboard demo database

The dashboard demonstration uses a separate database:

```text
retail_dw_dashboard_demo
```

The demo database is intentionally separate from the completed warehouse database.

To prepare the dashboard demo database, run:

```powershell
py dashboard/demo/setup_demo_db.py
```

Follow the confirmation prompt.

To execute the dashboard demonstration pipeline:

```powershell
py dashboard/demo/run_demo_pipeline.py
```

The demo pipeline processes a portion of the dataset to provide realistic dashboard activity.

**Important distinction:** The dashboard demo database is not the same as the completed full-run warehouse database. Its partial transaction counts are intended for demonstrating the monitoring interface and should not be treated as the final full-dataset results.

---

## 12. Automated Testing and Verification

The project includes automated tests for different parts of the implementation.

### Running unit tests

From the main project directory:

```powershell
py -m pip install pytest
py -m pytest tests -q
```

The unit tests cover the application's main logic and components.

Some integration and query tests require MySQL.

### Database testing

The integration tests use separate test databases rather than intentionally modifying the protected project databases.

The project uses separate databases for different verification activities, including:

- `retail_dw_test`
- `retail_dw_query_test`
- `retail_dw_bonus_test`

The completed full warehouse run is stored in `retail_dw_test`.

The dashboard demonstration uses `retail_dw_dashboard_demo`.

### Full warehouse verification

The completed full-run warehouse was verified using:

```powershell
py tests/verify_final_run.py
```

The final verification script passed:

**22 out of 22 checks.**

The completed warehouse contained the following results:

| Metric | Verified result |
|---|---:|
| Total fact records | 397,884 |
| Online transactions | 278,740 |
| Periodic transactions | 119,144 |
| Total revenue | 8,911,407.904 |
| Online revenue | 6,075,186.073 |
| Periodic revenue | 2,836,221.831 |
| Customers | 4,338 |
| Products | 3,665 |
| Suppliers | 5 |
| Stores | 5 |
| Time dimension records | 8,976 |
| Periodic groups | 48 |
| Shopping carts | 18,532 |
| Shed transactions recovered | 70,413 |
| Pending shed transactions | 0 |
| Unmatched transactions | 0 |

The full-run verification also checked transaction loading, source record identifiers, and warehouse consistency.

### Testing notes

The project includes tests for:

- Data cleaning and preparation
- MESHJOIN processing
- Stream buffer behaviour
- Database loading
- Load shedding and recovery
- Transaction uniqueness
- Dashboard API behaviour
- Optional Live_Cache functionality
- OLAP query execution and results

The dashboard demonstration and full warehouse verification use separate databases and should be evaluated separately.

---

## 13. Known Limitations

The project has the following limitations:

1. The original Excel dataset is required locally because it is not included in the ZIP.
2. Each normal application start re-reads and cleans the Excel dataset before processing begins.
3. Periodic load shedding depends on processing timing and the incoming transaction rate.
4. Periodic groups contain approximately 2,263 to 2,710 transactions, while the stream buffer capacity is 1,000.
5. The database creation script uses `retail_dw` by default. A different database name must be configured consistently in the SQL script and application.
6. Shed periodic transactions require non-peak processing mode for recovery.
7. The dashboard demonstration uses a separate, partially processed database and does not represent the full warehouse run.
8. The dashboard is a local development application and requires its backend and frontend to be running separately.

---

## 14. Project Completion

RetailPulse DW implements a complete data warehouse workflow for processing online and periodic retail sales.

The project includes:

- Data cleaning and preparation
- Deterministic online and periodic transaction assignment
- Customer and product Master Data generation
- MySQL star-schema design
- MESHJOIN-based transaction enrichment
- Multithreaded online and periodic processing
- Transaction prioritization
- Periodic load shedding and recovery
- Optional Live_Cache functionality
- 20 OLAP queries
- A monitoring and business analytics dashboard
- Automated testing and full-run verification

The completed full warehouse run successfully processed all 397,884 cleaned transactions, with no unmatched transactions and no pending shed transactions.

The dashboard provides a separate visual demonstration of pipeline activity, warehouse information, load shedding, and business analytics.

---

## 15. References

1. Chen, D., Sain, S. L., and Guo, K. *Online Retail*. UCI Machine Learning Repository.  
   https://archive.ics.uci.edu/dataset/352/online+retail

2. MySQL Documentation.  
   https://dev.mysql.com/doc/

3. Python Documentation.  
   https://docs.python.org/3/

4. pandas Documentation.  
   https://pandas.pydata.org/docs/

5. React Documentation.  
   https://react.dev/

6. FastAPI Documentation.  
   https://fastapi.tiangolo.com/

7. Vite Documentation.  
   https://vite.dev/