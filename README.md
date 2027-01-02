# SF Weather Pipeline

A small end-to-end data pipeline I built to learn data engineering. Every day it pulls a 14-day San Francisco weather forecast from a public API, stores it in Postgres, transforms it with dbt, and tests the results. Airflow runs the whole thing automatically.

![Airflow DAG](docs/airflow-dag.png)

## How it works

Open-Meteo API -> Airflow (extract, load) -> Postgres raw tables -> dbt run (staging models, daily summary) -> dbt test

1. **Extract:** an Airflow task calls the Open-Meteo forecast API (no key needed).
2. **Load:** a second task writes hourly and daily data into Postgres with upserts, so re-running never creates duplicates. A history table keeps a snapshot of each day's forecast.
3. **Transform:** a dbt run task builds cleaned staging models and a daily_weather_summary table (high, low and average temperature, total rain, daylight hours).
4. **Test:** a dbt test task checks for nulls and duplicates in the staging models and the summary table (12 tests). If a test fails, the run turns red.

## Tools

Apache Airflow 3 (Docker Compose), PostgreSQL 16, dbt Core with the Postgres adapter, Docker, Python, SQL.

## Project layout

- dags/sf_weather.py: the Airflow DAG (extract, load, dbt run, dbt test)
- Dockerfile: builds an Airflow image with dbt installed in its own virtual environment
- docker-compose.override.yaml: adds the warehouse Postgres container and shares the dbt project with Airflow
- dbt/: the dbt project (staging models, daily summary mart, tests)
- dbt_profiles/: the dbt connection profile used inside Docker (a local test database login)
- docs/: screenshots

## Running it locally

1. Download Airflow's Docker Compose file for version 3.4.0 from the Airflow docs and save it as docker-compose.yaml in this folder.
2. Create the folders logs, plugins and config, and a .env file containing two lines: AIRFLOW_UID=50000 and AIRFLOW_IMAGE_NAME=airflow-with-dbt:3.4.0
3. Build the image: docker build -t airflow-with-dbt:3.4.0 .
4. Run docker compose up airflow-init, then docker compose up -d.
5. In the Airflow UI (http://localhost:8080, login airflow / airflow), create a Postgres connection named warehouse pointing to host warehouse-db, port 5432, with the database, user and password all set to warehouse.
6. Turn on the sf_weather_daily DAG and trigger it. All four tasks should turn green.

The warehouse login is a local test database only.

## What I learned

Docker and Docker Compose, orchestration with Airflow, idempotent loads, history tables, running dbt from an orchestrator, dbt layers (sources, staging, marts), and data tests.

## Next steps

- Add a dashboard on the summary table
- Load observed weather from the historical API and compare it with the forecast
