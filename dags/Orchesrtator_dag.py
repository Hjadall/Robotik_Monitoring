from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Default settings
default_args = {
    'owner': 'Huthaifa',
    'depends_on_past': False,
    'start_date': datetime(2024, 3, 10),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'robotics_medallion_factory',
    default_args=default_args,
    description='Automated Robotics Data Pipeline (Bronze -> Silver -> Gold)',
    schedule_interval='@hourly', 
    catchup=False,
) as dag:

    # Common command prefix to make it cleaner
    # We use 'docker exec -t' to run commands on the already-running spark_master container
    spark_submit_base = "docker exec -t spark_master spark-submit --master spark://spark_master:7077 --conf spark.jars.ivy=/tmp/.ivy2"

    # TASK 1: Bronze
    run_bronze = BashOperator(
        task_id='ingest_raw_telemetry',
        bash_command=f'{spark_submit_base} --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.1.0 /opt/bitnami/spark/jobs/bronze_job.py'
    )

    # TASK 2: Silver
    run_silver = BashOperator(
        task_id='clean_and_structure_data',
        bash_command=f'{spark_submit_base} --packages io.delta:delta-spark_2.12:3.1.0 /opt/bitnami/spark/jobs/silver_job.py'
    )

    # TASK 3: Gold
    run_gold = BashOperator(
        task_id='generate_fleet_analytics',
        bash_command=f'{spark_submit_base} --packages io.delta:delta-spark_2.12:3.1.0 /opt/bitnami/spark/jobs/gold_job.py'
    )

    # Dependency Chain
    run_bronze >> run_silver >> run_gold