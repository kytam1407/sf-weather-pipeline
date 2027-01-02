import requests
from datetime import datetime
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator

URL = ("https://api.open-meteo.com/v1/forecast?latitude=37.7749&longitude=-122.4194"
       "&daily=sunset,sunrise&hourly=temperature_2m,rain&models=ncep_gfs_seamless"
       "&timezone=America%2FLos_Angeles&forecast_days=14"
       "&wind_speed_unit=mph&temperature_unit=fahrenheit&precipitation_unit=inch")

DBT = ("cd /opt/airflow/dbt && /home/airflow/dbt_venv/bin/dbt {cmd} "
       "--profiles-dir /opt/airflow/dbt_profiles "
       "--target-path /tmp/dbt_target --log-path /tmp/dbt_logs")


@dag(
    dag_id="sf_weather_daily",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2},
    tags=["practice"],
)
def sf_weather_daily():

    @task
    def extract():
        r = requests.get(URL, timeout=30)
        r.raise_for_status()
        return r.json()

    @task
    def load(data: dict):
        hook = PostgresHook(postgres_conn_id="warehouse")

        hook.run("""
            CREATE TABLE IF NOT EXISTS sf_hourly (
                ts TIMESTAMP PRIMARY KEY,
                temp_f REAL,
                rain_in REAL,
                loaded_at TIMESTAMP DEFAULT now());

            CREATE TABLE IF NOT EXISTS sf_daily (
                date DATE PRIMARY KEY,
                sunrise TIMESTAMP,
                sunset TIMESTAMP,
                loaded_at TIMESTAMP DEFAULT now());

            CREATE TABLE IF NOT EXISTS sf_hourly_history (
                forecast_date DATE,
                ts TIMESTAMP,
                temp_f REAL,
                rain_in REAL,
                loaded_at TIMESTAMP DEFAULT now(),
                PRIMARY KEY (forecast_date, ts));
        """)

        h = data["hourly"]
        for ts, t, rain in zip(h["time"], h["temperature_2m"], h["rain"]):
            hook.run("""
                INSERT INTO sf_hourly (ts, temp_f, rain_in) VALUES (%s, %s, %s)
                ON CONFLICT (ts) DO UPDATE SET
                    temp_f = EXCLUDED.temp_f,
                    rain_in = EXCLUDED.rain_in,
                    loaded_at = now();
            """, parameters=(ts, t, rain))

        d = data["daily"]
        for day, sr, ss in zip(d["time"], d["sunrise"], d["sunset"]):
            hook.run("""
                INSERT INTO sf_daily (date, sunrise, sunset) VALUES (%s, %s, %s)
                ON CONFLICT (date) DO UPDATE SET
                    sunrise = EXCLUDED.sunrise,
                    sunset = EXCLUDED.sunset,
                    loaded_at = now();
            """, parameters=(day, sr, ss))

        hook.run("""
            INSERT INTO sf_hourly_history (forecast_date, ts, temp_f, rain_in)
            SELECT CURRENT_DATE, ts, temp_f, rain_in FROM sf_hourly
            ON CONFLICT (forecast_date, ts) DO UPDATE SET
                temp_f = EXCLUDED.temp_f,
                rain_in = EXCLUDED.rain_in,
                loaded_at = now();
        """)

    dbt_run = BashOperator(task_id="dbt_run", bash_command=DBT.format(cmd="run"))
    dbt_test = BashOperator(task_id="dbt_test", bash_command=DBT.format(cmd="test"))

    loaded = load(extract())
    loaded >> dbt_run >> dbt_test


sf_weather_daily()
