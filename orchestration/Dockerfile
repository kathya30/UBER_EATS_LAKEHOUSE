FROM apache/airflow:2.10.5-python3.11

# Airflow + Databricks provider, pinned with Airflow's official constraints so versions are compatible.
RUN pip install --no-cache-dir "apache-airflow==2.10.5" apache-airflow-providers-databricks \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"

# dbt lives in its own virtualenv so its dependencies can never clash with Airflow's.
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core>=1.10,<2" "dbt-databricks>=1.10,<2"
