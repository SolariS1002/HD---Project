from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from pendulum import datetime
import psycopg2
import csv
from dateutil import parser

@dag(
    dag_id='etl_stg_sprzedaz',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['etl', 'staging']
)
def etl_stg_sprzedaz():

    @task()
    def load_stg_sprzedaz():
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
                cur.execute("DELETE FROM staging.stg_sprzedaz;")
                with open(csv_path, mode='r', encoding='ISO-8859-1') as file:
                    reader = csv.DictReader(file)
                    for row in reader:
                        try:
                            # Walidacja wymaganych pól
                            if not all([row['InvoiceNo'], row['StockCode'], row['Quantity'], row['InvoiceDate'], row['UnitPrice'], row['Country']]):
                                raise ValueError("Brakuje danych w wymaganych polach")

                            invoice_no = row['InvoiceNo']
                            stock_code = row['StockCode']
                            quantity = int(float(row['Quantity']))
                            invoice_date = parser.parse(row['InvoiceDate'])
                            unit_price = float(row['UnitPrice'])

                            # Obsługa brakującego CustomerID
                            customer_id = int(float(row['CustomerID'])) if row['CustomerID'].strip() else None
                            country = row['Country']

                            cur.execute("""
                                INSERT INTO staging.stg_sprzedaz (
                                    invoice_no, stock_code, quantity, invoice_date, unit_price, customer_id, country
                                )
                                VALUES (%s, %s, %s, %s, %s, %s, %s);
                            """, (
                                invoice_no, stock_code, quantity, invoice_date, unit_price, customer_id, country
                            ))

                        except Exception as e:
                            print(f"Błąd dla rekordu: {row} — {e}")

    load_stg_sprzedaz()

etl_stg_sprzedaz_dag = etl_stg_sprzedaz()
