from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from datetime import datetime
import requests, xmltodict, json, pathlib
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="fx_rates_daily_4",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["bootcamp-de"],
) as dag:
    @task()
    def fetch_rates(run_dt: str):
        url = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml"
        raw = requests.get(url, timeout=30).text
        data = xmltodict.parse(raw)
        out_dir = pathlib.Path("data") / run_dt
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / "eurofx.json"
        json.dump(data, open(path, "w"))
        return str(path)        # pushed to XCom
    
    starting_bash = BashOperator(
    task_id="starting_bash",
    bash_command="echo 'Starting FX Rates DAG for {{ ds }}'",
    )
    
    @task()
    def transform_rates(json_path: str, run_dt: str):
        raw = json.load(open(json_path))
        cubes = raw["gesmes:Envelope"]["Cube"]["Cube"]["Cube"]  # tiny XML shape
        rows = [
            {"base": "EUR", "quote": c["@currency"], "rate": c["@rate"]}
            for c in cubes
        ]
        return rows            # list of dicts -> XCom
    
    create_fx_table = SQLExecuteQueryOperator(
        task_id="create_fx_table",
        conn_id="my_postgres",
        sql="""
        CREATE TABLE IF NOT EXISTS fx_rates (
            base_currency  text,
            quote_currency text,
            rate           numeric,
            run_date       date,
            PRIMARY KEY (quote_currency, run_date)
        );
        """,
    )
    
    load_fx = SQLExecuteQueryOperator(
        task_id="upsert_rates",
        conn_id="my_postgres",
            sql="""
            WITH data AS (
                SELECT *
                FROM json_to_recordset(%(rows_json)s::json)
                    AS t(base text, quote text, rate numeric)
                ),
            upsert AS (
                INSERT INTO fx_rates (base_currency, quote_currency, rate, run_date)
                SELECT base, quote, rate, %(run_dt)s::date
                FROM data
                ON CONFLICT (quote_currency, run_date) DO UPDATE
                    SET rate = EXCLUDED.rate,
                        base_currency = EXCLUDED.base_currency
                RETURNING 1
            )
            SELECT COUNT(*) FROM upsert;
            """,
            parameters={
                "rows_json": "{{ ti.xcom_pull(task_ids='transform_rates') | tojson }}",
                "run_dt": "{{ ds }}"
            },
            do_xcom_push=True,
    )
    
    audit = BashOperator(
    task_id="echo_count",
    bash_command="""
    echo "Inserted {{ ti.xcom_pull(task_ids='upsert_rates')[0][0] }} rows for {{ ds }}"
    """,)
    
    fetch_rates_task = fetch_rates(run_dt="{{ ds }}")
    transform_rates_task = transform_rates(json_path=fetch_rates_task, run_dt="{{ ds }}")

    starting_bash >> fetch_rates_task >> transform_rates_task >> create_fx_table >> load_fx >> audit
    