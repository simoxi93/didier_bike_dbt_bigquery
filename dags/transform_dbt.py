import os
from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

DBT_PROJECT_DIR = "/opt/airflow/dbt_bike"
DBT_PROFILES_DIR = "/opt/airflow/dbt_bike"

# DAG

default_args = {
    "owner": "simo",
    "depends_on_past": False,
    "start_date": datetime.now().replace(hour=0, minute=0, second=0, microsecond=0),
    "email_on_failure": False,
    "email_on_retry": False,
}

dag = DAG(
    dag_id="transforme_dbt",
    default_args=default_args,
    description="medaillon architecture DBT ",
    schedule=None,
    start_date=None,
)

start = EmptyOperator(task_id="start", dag=dag)

run_bronze = BashOperator(
    task_id="dbt_run_bronze",
    bash_command=f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --select tag:bronze",
    execution_timeout=timedelta(minutes=10),
    dag=dag,
)
test_bronze = BashOperator(
    task_id="dbt_test_bronze",
    bash_command=f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --select tag:bronze --indirect-selection=empty",
    execution_timeout=timedelta(minutes=10),
    dag=dag,
)
run_silver = BashOperator(
    task_id="dbt_run_silver",
    bash_command=f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --select tag:silver",
    execution_timeout=timedelta(minutes=10),
    dag=dag,
)
test_silver = BashOperator(
    task_id="dbt_test_silver",
    bash_command=f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --select tag:silver",
    execution_timeout=timedelta(minutes=10),
    dag=dag,
)
run_gold = BashOperator(
    task_id="dbt_run_gold",
    bash_command=f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --select tag:gold",
    execution_timeout=timedelta(minutes=10),
    dag=dag,
)
test_gold = BashOperator(
    task_id="dbt_test_gold",
    bash_command=f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --select tag:gold",
    execution_timeout=timedelta(minutes=10),
    dag=dag,
)

end = EmptyOperator(task_id="end", dag=dag)

(
    start
    >> run_bronze
    >> test_bronze
    >> run_silver
    >> test_silver
    >> run_gold
    >> test_gold
    >> end
)
