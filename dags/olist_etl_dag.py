from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.python import PythonOperator
import oracledb
import os

default_args = {
    "owner": "olist",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="olist_etl",
    default_args=default_args,
    schedule="0 6 * * *",  # FIX: schedule_interval -> schedule
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["olist", "etl"],
) as dag:
    extract = DockerOperator(
        task_id="extract",
        image="olist-analytics-etl:latest",
        command="python etl/etl_extract.py",
        network_mode="olist-analytics_default",
        auto_remove=True,
    )

    transform = DockerOperator(
        task_id="transform",
        image="olist-analytics-etl:latest",
        command="python etl/etl_transform.py",
        network_mode="olist-analytics_default",
        auto_remove=True,
    )

    load = DockerOperator(
        task_id="load",
        image="olist-analytics-etl:latest",
        command="python etl/etl_load.py",
        network_mode="olist-analytics_default",
        auto_remove=True,
    )

    def _quality_check():
        conn = oracledb.connect(
            user=os.getenv("ORACLE_USER"),
            password=os.getenv("ORACLE_PASSWORD"),
            dsn=os.getenv("ORACLE_DSN"),
        )
        cur = conn.cursor()

        cur.execute("SELECT COUNT(*) FROM orders")
        count = cur.fetchone()[0]

        # ✅ FIX: simbolo > corretto (non HTML)
        assert count > 90000, f"Row count basso: {count}"

        conn.close()

    quality_check = PythonOperator(
        task_id="quality_check",
        python_callable=_quality_check,
    )

    # ✅ FIX: simboli >> corretti
    extract >> transform >> load >> quality_check
