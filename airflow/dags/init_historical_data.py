from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
from clickhouse_driver import Client
import os

DATA_PATH = '/opt/airflow/data/Online Retail.xlsx'
CHUNK_SIZE = 10000

def load_historical_data():
    if not os.path.exists(DATA_PATH):
        raise FileNotFoundError(f"Dataset not found at {DATA_PATH}. Did you mount the data folder?")

    client = Client(host='clickhouse')
    df = pd.read_excel(DATA_PATH, engine='openpyxl')
    df.dropna(subset=['CustomerID', 'InvoiceDate'], inplace=True)
    df['Revenue'] = df['Quantity'] * df['UnitPrice']
    df['Hour'] = df['InvoiceDate'].dt.hour
    df['DayOfWeek'] = df['InvoiceDate'].dt.dayofweek
    df = df[df['Revenue'] > 0]

    df_sorted = df.sort_values('InvoiceDate')
    total = len(df_sorted)
    historical = df_sorted.head(int(total * 0.8))

    rows = []
    for _, row in historical.iterrows():
        rows.append((
            str(row['InvoiceNo']),
            str(row['StockCode']),
            str(row['Description']),
            int(row['Quantity']),
            row['InvoiceDate'].to_pydatetime(),
            float(row['UnitPrice']),
            int(row['CustomerID']),
            str(row['Country']),
            float(row['Revenue']),
            int(row['Hour']),
            int(row['DayOfWeek'])
        ))
        if len(rows) >= CHUNK_SIZE:
            client.execute('INSERT INTO orders VALUES', rows)
            rows = []
    if rows:
        client.execute('INSERT INTO orders VALUES', rows)
    print(f'Historical data loaded: {len(historical)} rows')

with DAG('init_historical',
         start_date=datetime(2026, 5, 18),
         schedule_interval=None,
         catchup=False,
         tags=['init']) as dag:
    load_task = PythonOperator(
        task_id='load_historical',
        python_callable=load_historical_data
    )