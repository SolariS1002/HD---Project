from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2

@dag(
    dag_id='etl_fct_sprzedaz',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'dw']
)
def etl_fct_sprzedaz():

    @task()
    def load_fct_sprzedaz():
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
                # Czyści fakty przed załadowaniem
                cur.execute("DELETE FROM dw.fct_sprzedaz;")
                cur.execute("""
                    INSERT INTO dw.fct_sprzedaz (klient_id, produkt_id, data_id, ilosc, wartosc)
                    SELECT
                        k.id AS klient_id,
                        p.id AS produkt_id,
                        d.id AS data_id,
                        s.quantity AS ilosc,
                        s.quantity * s.unit_price AS wartosc
                    FROM staging.stg_sprzedaz s
                    JOIN dw.dim_klient k ON s.customer_id = k.id
                    JOIN dw.dim_produkt p ON s.stock_code = p.id
                    JOIN dw.dim_data d ON CAST(s.invoice_date AS DATE) = d.data
                    WHERE s.customer_id IS NOT NULL
                      AND s.stock_code IS NOT NULL
                      AND s.quantity > 0
                      AND s.unit_price >= 0
                """)

    load_fct_sprzedaz()

etl_fct_sprzedaz_dag = etl_fct_sprzedaz()
