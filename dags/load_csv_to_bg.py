import os
from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from google.cloud import bigquery
from google.oauth2 import service_account

PROJECT_ID = "spheric-duality-466712-a9"
DATASET_ID = "Didier_Bikes"
# DATA_PATH = "/Users/simo/airflow_docker/data"
# KEY_PATH = "/Users/simo/airflow_docker/keys/key.json"

DATA_PATH = "/opt/airflow/data"
KEY_PATH = "/opt/airflow/keys/key.json"


CSV_FILES = {
    "customers.csv": "customers",
    "order_items.csv": "order_items",
    "orders.csv": "orders",
    "products.csv": "products",
}


def load_data_to_bigquery(file_name, table_name):
    crendentials = service_account.Credentials.from_service_account_file(KEY_PATH)
    client = bigquery.Client(project=PROJECT_ID, credentials=crendentials)

    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        autodetect=True,
        write_disposition="WRITE_TRUNCATE",
    )

    file_path = os.path.join(DATA_PATH, file_name)
    with open(file_path, "rb") as source_file:
        load_job = client.load_table_from_file(
            source_file, table_id, job_config=job_config
        )
    load_job.result()
    print(f"the file {file_name} is load into {table_id}")


# load_data_to_bigquery("cars.csv", "cars")

# if __name__ == "__main__":
#    load_data_to_bigquery("cars.csv", "cars")

# load_tasks = []
# for file_name, table_name in CSV_FILES.items():
#    load_data_to_bigquery(file_name=file_name, table_name=table_name)


# DAG

default_args = {
    "owner": "simo",
    "depends_on_past": False,
    "start_date": datetime.now().replace(hour=0, minute=0, second=0, microsecond=0),
    "email_on_failure": False,
    "email_on_retry": False,
}

dag = DAG(
    dag_id="load_files_into_gcp",
    default_args=default_args,
    description="load from local to bigquery",
    schedule=None,
    start_date=None,
)

start = EmptyOperator(task_id="start", dag=dag)

# local file to bigquery
load_tasks = []
for file_name, table_name in CSV_FILES.items():
    task = PythonOperator(
        task_id=f"load_{table_name}_to_bigquery",
        python_callable=load_data_to_bigquery,
        op_kwargs={"file_name": file_name, "table_name": table_name},
    )
    load_tasks.append(task)

end = EmptyOperator(task_id="end", dag=dag)

start >> load_tasks >> end
