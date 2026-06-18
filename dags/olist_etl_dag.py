from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

default_args = {
    "owner": "olist",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

DISABLE_SQL = """
import oracledb
conn = oracledb.connect(user='OLIST_USER', password='OlistPass2024', dsn='oracle-xe:1521/XEPDB1')
cur = conn.cursor()
constraints = [
    ('OLIST_ORDER_ITEMS_DATASET', 'FK_ITEMS_ORDERS'),
    ('OLIST_ORDER_ITEMS_DATASET', 'FK_ITEMS_PRODUCTS'),
    ('OLIST_ORDER_ITEMS_DATASET', 'FK_ITEMS_SELLERS'),
    ('OLIST_ORDER_PAYMENTS_DATASET', 'FK_PAYMENTS_ORDERS'),
    ('OLIST_ORDER_REVIEWS_DATASET', 'FK_REVIEWS_ORDERS'),
    ('OLIST_ORDERS_DATASET', 'FK_ORDERS_CUSTOMERS'),
]
for table, fk in constraints:
    cur.execute(f'ALTER TABLE {table} DISABLE CONSTRAINT {fk}')
    print(f'DISABLE: {table} {fk}')
conn.commit()
conn.close()
"""

ENABLE_SQL = """
import oracledb
conn = oracledb.connect(user='OLIST_USER', password='OlistPass2024', dsn='oracle-xe:1521/XEPDB1')
cur = conn.cursor()
constraints = [
    ('OLIST_ORDERS_DATASET', 'FK_ORDERS_CUSTOMERS'),
    ('OLIST_ORDER_REVIEWS_DATASET', 'FK_REVIEWS_ORDERS'),
    ('OLIST_ORDER_PAYMENTS_DATASET', 'FK_PAYMENTS_ORDERS'),
    ('OLIST_ORDER_ITEMS_DATASET', 'FK_ITEMS_SELLERS'),
    ('OLIST_ORDER_ITEMS_DATASET', 'FK_ITEMS_PRODUCTS'),
    ('OLIST_ORDER_ITEMS_DATASET', 'FK_ITEMS_ORDERS'),
]
for table, fk in constraints:
    cur.execute(f'ALTER TABLE {table} ENABLE CONSTRAINT {fk}')
    print(f'ENABLE: {table} {fk}')
conn.commit()
conn.close()
"""

with DAG(
    dag_id="olist_etl",
    default_args=default_args,
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["olist", "etl"],
) as dag:
    disable_constraints = DockerOperator(
        task_id="disable_constraints",
        image="olist-analytics-spark-etl:latest",
        command=f'python -c "{DISABLE_SQL}"',
        network_mode="olist-analytics_default",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
    )

    run_etl = DockerOperator(
        task_id="run_etl",
        image="olist-analytics-spark-etl:latest",
        command="python etl/main.py",
        network_mode="olist-analytics_default",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
    )

    enable_constraints = DockerOperator(
        task_id="enable_constraints",
        image="olist-analytics-spark-etl:latest",
        command=f'python -c "{ENABLE_SQL}"',
        network_mode="olist-analytics_default",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
    )

    quality_check = DockerOperator(
        task_id="quality_check",
        image="olist-analytics-spark-etl:latest",
        command="""
        python -c "
import oracledb
conn = oracledb.connect(user='OLIST_USER', password='OlistPass2024', dsn='oracle-xe:1521/XEPDB1')
cur = conn.cursor()
cur.execute('SELECT COUNT(*) FROM OLIST_ORDERS_DATASET')
count = cur.fetchone()[0]
assert count > 90000, f'Row count basso: {count}'
conn.close()
print('OK QUALITY CHECK:', count)
"
        """,
        network_mode="olist-analytics_default",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
    )

    disable_constraints >> run_etl >> enable_constraints >> quality_check
