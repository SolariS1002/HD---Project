from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
from datetime import datetime
import psycopg2
import csv
from datetime import datetime as dt

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    dag_id='etl_stg_data',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['staging', 'etl']
) as dag:

    @task()
    def load_stg_data():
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
                cur.execute("DELETE FROM staging.stg_data;")
                with open(csv_path, mode='r', encoding='ISO-8859-1') as file:
                    reader = csv.DictReader(file)
                    for row in reader:
                        raw_date = row.get('InvoiceDate')
                        try:
                            # Format z myślnikami
                            try:
                                date = dt.strptime(raw_date, '%d-%m-%Y %H:%M')
                            except ValueError:
                                # Próba z formatem slashe
                                date = dt.strptime(raw_date, '%d/%m/%Y %H:%M')
                            
                            cur.execute("""
                                INSERT INTO staging.stg_data (invoice_date)
                                VALUES (%s);
                            """, (date,))
                        except Exception as e:
                            print(f"Błąd dla rekordu: {row} — {e}")

    load_stg_data()
