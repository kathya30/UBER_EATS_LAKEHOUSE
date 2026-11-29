# dbt layer

dbt turns the Databricks gold tables into tested, documented analytics marts.

```
gold.fact_order_sla ─► stg_order_sla ───────┐
gold.dim_merchant ───► stg_merchants_current ┼─► mart_merchant_sla_scorecard
                                              └─► mart_city_daily_kpis
gold.fact_orders ───────────────────────────────► mart_merchant_status_impact   (SCD2 as-of result)
```

Notebooks own ingestion and the incremental/streaming logic (Delta MERGE, watermarks, SCD2). dbt owns the
SQL transformations on top plus the tests and documentation.

## Run it (Windows PowerShell)
1. Databricks → **SQL Warehouses** → your serverless warehouse → **Connection details**: copy *Server hostname* and *HTTP path*.
   Databricks → profile → **Settings → Developer → Access tokens** → generate a token.
2. In the repo:
```powershell
cd dbt
python -m venv .venv
.\\.venv\\Scripts\\Activate.ps1
pip install -r requirements.txt
$env:DATABRICKS_HOST = "dbc-xxxx.cloud.databricks.com"     # no https://
$env:DATABRICKS_HTTP_PATH = "/sql/1.0/warehouses/xxxxxxxx"
$env:DATABRICKS_TOKEN = "dapi..."                           # never commit this
dbt debug --profiles-dir .
dbt build --profiles-dir .        # runs models AND tests in dependency order
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .   # lineage graph at http://localhost:8080
```
Models land in `uber_eats_lakehouse.staging` (views) and `uber_eats_lakehouse.marts` (tables).

## Tests
* generic: `unique`, `not_null`, `accepted_values`, `relationships` (every streamed order's merchant exists)
* singular (`tests/`): one current SCD2 row per merchant, rates within 0-1 and `sla_met <= delivered`, city/day grain
CI runs `dbt parse` on every push (no warehouse needed); the full `dbt build` runs against Databricks.
