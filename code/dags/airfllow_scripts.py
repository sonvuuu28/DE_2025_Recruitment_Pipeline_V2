from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import subprocess


with DAG(
    dag_id="scheduled_etl_cassandra_to_mysql",
    description="Scheduled ETL job to transfer data from Cassandra to MySQL using Spark every 5 minutes",
    start_date=datetime(2025, 12, 4),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["spark", "cassandra", "mysql"],
) as dag:

    task1 = BashOperator(
        task_id="scheduled_etl_task",
        bash_command="""
        docker exec de_project_v2-spark-master-1 /bin/bash -c "cd /opt/spark/code && python Spark.py"
        """,
    )

    task1
