from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'student',
    'retries': 5,
    'retry_delay': timedelta(seconds=20),
    'start_date': datetime(2026, 5, 18),
}

def task_success():
    import logging
    logging.info("This task always succeeds.")
    return "OK"

def task_with_retry(**context):
    import logging
    ti = context['ti']
    attempt = ti.try_number  # try_number начинается с 1
    logging.info(f"Current attempt: {attempt}")
    if attempt < 4:
        raise ValueError(f"Attempt {attempt} failed, will retry...")
    logging.info("Task finally succeeded on attempt %s", attempt)

with DAG('retry_demo',
         schedule_interval=None,
         default_args=default_args,
         catchup=False,
         tags=['demo']) as dag:

    t1 = PythonOperator(task_id='always_success', python_callable=task_success)
    t2 = PythonOperator(task_id='fail_until_retry', python_callable=task_with_retry)

    t1 >> t2