from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2

@dag(
    dag_id='etl_dim_data',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'dw']
)
def etl_dim_data():

    @task()
    def load_dim_data():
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
                # WAŻNE: czyścimy fakt i wymiar razem przez FK!
                cur.execute("TRUNCATE TABLE dw.fct_sprzedaz, dw.dim_data;")
                cur.execute("""
                    INSERT INTO dw.dim_data (data, dzien, miesiac, kwartal, rok)
                    SELECT DISTINCT
                        CAST(invoice_date AS date) AS data,
                        EXTRACT(day FROM invoice_date) AS dzien,
                        EXTRACT(month FROM invoice_date) AS miesiac,
                        EXTRACT(quarter FROM invoice_date) AS kwartal,
                        EXTRACT(year FROM invoice_date) AS rok
                    FROM staging.stg_data
                    WHERE invoice_date IS NOT NULL
                """)

    load_dim_data()

etl_dim_data_dag = etl_dim_data()
