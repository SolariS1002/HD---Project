from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2
import csv

@dag(
    dag_id='etl_stg_klient',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'staging']
)
def etl_stg_klient():

    @task()
    def load_stg_klient():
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
                cur.execute("DELETE FROM staging.stg_klient;")
                with open(csv_path, mode='r', encoding='ISO-8859-1') as file:
                    reader = csv.DictReader(file)
                    for row in reader:
                        if row['CustomerID'] and row['Country']:
                            try:
                                cur.execute("""
                                    INSERT INTO staging.stg_klient (customer_id, country)
                                    VALUES (%s, %s);
                                """, (int(row['CustomerID']), row['Country']))
                            except Exception as e:
                                print(f"Błąd dla rekordu: {row} — {e}")

    load_stg_klient()

etl_stg_klient_dag = etl_stg_klient()
