# Airflow orchestration

One DAG, `uber_eats_daily_pipeline`, runs the whole platform in order:

```
run_batch_pipeline ──► run_streaming_pipeline ──► dbt_build (models + 22 tests)
 (Databricks job)         (Databricks job)           (dbt-databricks, SQL warehouse)
```
Databricks does the processing; Airflow schedules, orders, retries (1 retry, 5 min) and fails the run if a dbt test fails.

## Run it (Docker Desktop must be running)
1. `copy .env.example .env`, then open `.env` in Notepad and fill in every line. The token only ever goes in this file.
2. From this folder:
```powershell
docker compose up -d --build        # first build takes several minutes
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```
3. Open http://localhost:8080, sign in as `admin` with that password, un-pause **uber_eats_daily_pipeline**, press **Trigger**.
4. Stop when done: `docker compose down`.

Pre-requisite: both Databricks jobs must exist (they are created by the bundle deploy, Workflows tab). Put their exact names in `.env`.
