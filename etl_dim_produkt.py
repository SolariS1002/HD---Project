from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2

@dag(
    dag_id='etl_dim_produkt',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'dw']
)
def etl_dim_produkt():

    @task()
    def load_dim_produkt():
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
                cur.execute("TRUNCATE TABLE dw.fct_sprzedaz, dw.dim_produkt;")
                cur.execute("""
                    INSERT INTO dw.dim_produkt (id, nazwa, cena)
                    SELECT id, nazwa, cena
                    FROM (
                        SELECT
                            stock_code AS id,
                            TRIM(description) AS nazwa,
                            unit_price AS cena,
                            ROW_NUMBER() OVER (PARTITION BY stock_code ORDER BY unit_price DESC) AS rn
                        FROM staging.stg_produkt
                        WHERE stock_code IS NOT NULL
                          AND LENGTH(TRIM(description)) > 0
                          AND unit_price >= 0
                    ) t
                    WHERE rn = 1
                """)

    load_dim_produkt()

etl_dim_produkt_dag = etl_dim_produkt()
