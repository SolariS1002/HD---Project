from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2
import csv

@dag(
    dag_id='etl_stg_produkt',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'staging']
)
def etl_stg_produkt():

    @task()
    def load_stg_produkt():
        csv_path = '/home/sole/airflow/dags/data/OnlineRetail.csv'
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
                cur.execute("DELETE FROM staging.stg_produkt;")
                with open(csv_path, mode='r', encoding='ISO-8859-1') as file:
                    reader = csv.DictReader(file)
                    for row in reader:
                        if row['StockCode'] and row['Description'] and row['UnitPrice']:
                            try:
                                cur.execute("""
                                    INSERT INTO staging.stg_produkt (stock_code, description, unit_price)
                                    VALUES (%s, %s, %s);
                                """, (row['StockCode'], row['Description'], float(row['UnitPrice'])))
                            except Exception as e:
                                print(f"Błąd dla rekordu: {row} — {e}")

    load_stg_produkt()

etl_stg_produkt_dag = etl_stg_produkt()
