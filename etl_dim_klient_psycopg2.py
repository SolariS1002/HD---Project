from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2
import csv
import os

@dag(
    dag_id='etl_dim_klient_psycopg2',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'psycopg2']
)
def etl_dim_klient_psycopg2():

    @task()
    def load_dim_klient():
        # Ścieżka do pliku CSV
        csv_path = '/home/sole/airflow/dags/data/OnlineRetail.csv'

        # Pobranie połączenia z Airflow
        conn = BaseHook.get_connection("postgres_dwh")

        # Parametry połączenia psycopg2
        pg_conn = psycopg2.connect(
            host=conn.host,
            port=conn.port,
            dbname=conn.schema,
            user=conn.login,
            password=conn.password
        )

        with pg_conn:
            with pg_conn.cursor() as cur:
                with open(csv_path, mode='r', encoding='ISO-8859-1') as file:
                    reader = csv.DictReader(file)
                    inserted = 0
                    for row in reader:
                        if row['CustomerID'] and row['Country']:
                            try:
                                cur.execute("""
                                    INSERT INTO dim_klient (id, kraj)
                                    VALUES (%s, %s)
                                    ON CONFLICT DO NOTHING;
                                """, (row['CustomerID'], row['Country']))
                                inserted += 1
                            except Exception as e:
                                print(f"Błąd dla rekordu: {row} — {e}")
                    print(f"✅ Załadowano {inserted} wierszy do dim_klient")

    load_dim_klient()

etl_dim_klient_psycopg2_dag = etl_dim_klient_psycopg2()
