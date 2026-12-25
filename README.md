# SF Weather Pipeline

A small end-to-end data pipeline I built to learn data engineering. It pulls a 14-day San Francisco weather forecast from a public API every day, stores it in Postgres, and turns it into a daily summary table with dbt.

## How it works
stop
cat > README.md << 'EOF'
# SF Weather Pipeline

A small end-to-end data pipeline I built to learn data engineering. It pulls a 14-day San Francisco weather forecast from a public API every day, stores it in Postgres, and turns it into a daily summary table with dbt.

## How it works

Open-Meteo API -> Airflow DAG (extract, load) -> Postgres raw tables -> dbt staging models -> dbt daily summary

1. **Extract:** an Airflow task calls the Open-Meteo forecast API (no key needed).
2. **Load:** a second task writes hourly and daily data into Postgres with upserts, so re-running never creates duplicates. A history table keeps a snapshot of each day's forecast.
3. **Transform:** dbt builds cleaned staging models and a daily_weather_summary table (high, low and average temperature, total rain, daylight hours).
4. **Test:** dbt tests check for nulls and duplicates in the staging models and the summary table (12 tests).

## Tools

Airflow 3 (Docker Compose), PostgreSQL 16, dbt Core with the Postgres adapter, Python, SQL.

## Project layout

- dags/sf_weather.py: the Airflow DAG (extract and load)
- docker-compose.override.yaml: adds the warehouse Postgres container to Airflow's compose file
- dbt/: the dbt project (staging models, daily summary mart, tests)

## Running it locally

1. Download Airflow's Docker Compose file for version 3.4.0 from the Airflow docs and put it next to docker-compose.override.yaml.
2. Create the folders dags, logs, plugins and config, and a .env file containing AIRFLOW_UID=50000.
3. Run docker compose up airflow-init, then docker compose up -d.
4. In the Airflow UI (http://localhost:8080), create a Postgres connection named warehouse pointing to host warehouse-db, port 5432, with the database, user and password all set to warehouse.
5. Turn on the sf_weather_daily DAG and trigger it.
6. Install dbt (pip install dbt-core dbt-postgres), set up a profile named weather_dbt that connects to localhost:5433, then run dbt run and dbt test from the dbt/ folder.

The warehouse login is a local test database only.

## What I learned

Docker and Docker Compose, orchestration with Airflow, idempotent loads, history tables, dbt layers (sources, staging, marts), and data tests.

## Next steps

- Run dbt run and dbt test automatically from Airflow after each load
- Add a dashboard on the summary table
