from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
from clickhouse_driver import Client
import os

DATA_PATH = '/opt/airflow/data/Online Retail.xlsx'
CHUNK_SIZE = 200  # количество записей за один запуск

# Файл-счётчик обработанных записей (лежит внутри контейнера)
COUNTER_FILE = '/tmp/stream_counter.txt'

def stream_data():
    if not os.path.exists(DATA_PATH):
        raise FileNotFoundError(f"Dataset not found at {DATA_PATH}")

    client = Client(host='clickhouse')
    df = pd.read_excel(DATA_PATH, engine='openpyxl')
    df.dropna(subset=['CustomerID', 'InvoiceDate'], inplace=True)
    df['Revenue'] = df['Quantity'] * df['UnitPrice']
    df['Hour'] = df['InvoiceDate'].dt.hour
    df['DayOfWeek'] = df['InvoiceDate'].dt.dayofweek
    df = df[df['Revenue'] > 0]

    df_sorted = df.sort_values('InvoiceDate')
    total = len(df_sorted)
    # берём последние 20% как "новые" данные
    streaming = df_sorted.tail(int(total * 0.2))

    # читаем, сколько записей уже обработано
    start_idx = 0
    if os.path.exists(COUNTER_FILE):
        with open(COUNTER_FILE, 'r') as f:
            start_idx = int(f.read().strip())

    if start_idx >= len(streaming):
        print("All streaming data has been processed. Nothing to do.")
        return

    end_idx = min(start_idx + CHUNK_SIZE, len(streaming))
    chunk = streaming.iloc[start_idx:end_idx]

    rows = []
    for _, row in chunk.iterrows():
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
    client.execute('INSERT INTO orders VALUES', rows)
    print(f"Inserted {len(rows)} rows (total progress: {end_idx}/{len(streaming)})")

    # сохраняем новое состояние счётчика
    with open(COUNTER_FILE, 'w') as f:
        f.write(str(end_idx))

with DAG('stream_orders',
         start_date=datetime(2026, 5, 18),
         schedule_interval=timedelta(minutes=2),
         catchup=False,
         tags=['streaming']) as dag:
    stream_task = PythonOperator(
        task_id='stream_chunk',
        python_callable=stream_data
    )