from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'Pedro Galera',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

SPARK_CMD_PREFIX = (
    'python -m pip install pyspark && '
    'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && '
    'export SPARK_LOCAL_IP=127.0.0.1 && '
    'export PYSPARK_SUBMIT_ARGS="--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 pyspark-shell" && '
)

with DAG(
    dag_id='iot_medallion_pipeline',
    default_args=default_args,
    description='Pipeline Big Data IoT - Arquitectura Medallón',
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['iot', 'big_data', 'medallion'],
) as dag:

    t1_generate_data = BashOperator(
        task_id='generate_iot_data',
        bash_command='python /opt/airflow/dags/jobs/generate_iot_data.py'
    )

    t2_load_bronze = BashOperator(
        task_id='load_bronze_hdfs',
        bash_command='python -m pip install hdfs && python /opt/airflow/dags/jobs/load_bronze_hdfs.py'
    )

    t3_validate_raw = BashOperator(
        task_id='validate_raw',
        bash_command='python /opt/airflow/dags/jobs/validate_raw.py'
    )

    t4_bronze_to_silver = BashOperator(
        task_id='bronze_to_silver',
        bash_command=SPARK_CMD_PREFIX + 'python /opt/airflow/dags/jobs/bronze_to_silver.py',
        execution_timeout=timedelta(minutes=10)
    )

    t5_silver_to_gold = BashOperator(
        task_id='silver_to_gold',
        bash_command=SPARK_CMD_PREFIX + 'python /opt/airflow/dags/jobs/silver_to_gold.py',
        execution_timeout=timedelta(minutes=10)
    )

    t6_provision_superset = BashOperator(
        task_id='provision_superset_dashboard',
        bash_command='python -m pip install requests && python /opt/airflow/dags/jobs/provision_superset_dashboard.py'
    )

    t1_generate_data >> t2_load_bronze >> t3_validate_raw >> t4_bronze_to_silver >> t5_silver_to_gold >> t6_provision_superset