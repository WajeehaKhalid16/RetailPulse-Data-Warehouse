# RetailPulse | Data Warehouse Monitoring (dashboard)

A read-only web dashboard for the RetailPulse data warehouse project. It is separate from the project's six
submission folders and does not change how the pipeline works; the terminal program (`Mesh-Join/main.py`)
runs exactly as before.

* `backend/`  - FastAPI API. Read-only MySQL session, GET endpoints only, listens on 127.0.0.1.
* `frontend/` - React + Vite + Recharts.

Every number comes from MySQL or from the pipeline's status file. Nothing is mocked. If a value does not
exist, the dashboard shows "Not available"; if the pipeline is not running, it shows "Stopped".

## 1. Install (once)

```powershell
py -m pip install -r dashboard/backend/requirements.txt
```

```powershell
npm install --prefix dashboard/frontend
```

## 2. Start the backend API (terminal 1)

```powershell
py dashboard/backend/run_api.py
```

Press Enter for host, port and user, then type the MySQL password (hidden). The database is
`retail_dw_test` unless you pass `--database <name>`; it is fixed for the session.

## 3. Start the frontend (terminal 2)

```powershell
npm run dev --prefix dashboard/frontend
```

## 4. Open the dashboard

http://127.0.0.1:5173

## 5. Stop

Press `Ctrl+C` in each of the two terminals.

## Live pipeline values (optional)

The buffer, the transactions in H, the modes and the speeds exist only inside the running pipeline. To show
them, start the pipeline with the optional status file (off by default):

```powershell
py Mesh-Join/main.py --status-file logs/pipeline_status.json
```

The pipeline then writes its status every 2 seconds (atomic write, no credentials) and a final state when it
exits. The dashboard shows **Running** while the file is fresh, otherwise **Stopped** with the values labelled
"last run". Without the option the page shows the database-derived values and "Not available" for the rest.
The dashboard never starts or controls the pipeline. Use the same database for the pipeline and the dashboard.

## Pages

| Page | Source |
|---|---|
| Overview | Fact_Sales and the dimensions (counts, revenue, monthly revenue, stores, top products), shed_table, Live_Cache |
| Live Pipeline | status file (live / last run) + periodic_sales_data, Fact_Sales, Live_Cache |
| Load Shedding | shed_table (totals, per periodic group, per-minute shed and recovery times) |
| Data Warehouse | information_schema (tables, columns, foreign keys) + exact row counts |
| Business Analytics | the statements of `Queries-DW/olap_queries.sql` (Q1, Q2, Q4, Q7, Q9, Q10, Q12, Q14, Q16, Q19, Q20), cached |

Analytics are computed in the background and cached (Q16 is heavy); each panel shows when it was computed.
Q20 is read through the existing view if present; the dashboard never creates it - otherwise the SELECT of the
view's definition is run directly.

## Safety

* The MySQL session is `READ ONLY` (verified at connect) and every statement must be a single SELECT/WITH.
* The password is typed at start, kept in memory only, and never returned by any endpoint.
* Tests: `py -m pytest dashboard/backend/tests -q`
