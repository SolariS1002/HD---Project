from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2

@dag(
    dag_id='etl_dim_klient',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'dw']
)
def etl_dim_klient():

    @task()
    def load_dim_klient():
        conn = BaseHook.get_connection("postgres_dwh")
        pg_conn = psycopg2.connect(
            host=conn.host,
            port=conn.port,
            dbname=conn.schema,
            user=conn.login,
            password=conn.password
        )
        with pg_conn:
            with pg_conn.cursor() as cur:
                cur.execute("TRUNCATE TABLE dw.fct_sprzedaz, dw.dim_klient;")
                cur.execute("""
                    INSERT INTO dw.dim_klient (id, kraj)
                    SELECT id, kraj
                    FROM (
                        SELECT
                            customer_id AS id,
                            TRIM(UPPER(country)) AS kraj,
                            ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY country) AS rn
                        FROM staging.stg_klient
                        WHERE customer_id IS NOT NULL
                          AND LENGTH(TRIM(country)) > 0
                    ) t
                    WHERE rn = 1
                """)

    load_dim_klient()

etl_dim_klient_dag = etl_dim_klient()
