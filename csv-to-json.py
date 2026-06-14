# datetime and timedelta is used for scheduling the DAG
import datetime as dt
from datetime import timedelta

# Airflow imports brings in important libraries required for building the DAG
from airflow import DAG

# Bash and Python operators are used to build tasks in the DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# pandas to easily convert CSV to JSON
import pandas as pd

def CSVToJson ():
    df = pd.read_csv('/home/suraj19456/data.csv')
    for _,r in df.iterrows():
        print(r['name'])
    df.to_json('/home/suraj19456/fromAirflow.json', orient='records')

default_args = {
        'owner': 'suraj19456',
        'start_date': dt.datetime(2026, 6, 14),
        'retries': 1,
        'retry_delay': dt.timedelta(minutes=5)
}

with DAG('MyCSVDAG',
         default_args=default_args,
         schedule=timedelta(minutes=5),
         catchup=False
         ) as dag:

    print_starting = BashOperator(
            task_id='starting',
            bash_command='echo "I am reading the CSV now....."'
    )

    CSVJson = PythonOperator(
            task_id='convertCSVtoJson',
            python_callable=CSVToJson
    )

    print_starting >> CSVJson

