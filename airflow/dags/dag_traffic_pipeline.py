from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'data_platform_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    'traffic_data_platform_pipeline',
    default_args=default_args,
    description='Automated multi-city incidents and Hanoi traffic-flow pipelines',
    schedule_interval='*/5 * * * *',  # Every 5 minutes (Real-time Urban Traffic)
    catchup=False,
    max_active_runs=1,
    tags=['traffic', 'multi-city', 'realtime', 'lakehouse', 'elt'],
) as dag:

    # Incident collectors publish to Kafka; the downstream consumer persists their batches to Bronze.
    task_ingest_incidents_bronze = BashOperator(
        task_id='publish_multi_city_incidents_to_kafka',
        bash_command='python /opt/airflow/collector/multi_city_collector.py',
    )

    # 2. Silver Transformation: Chuẩn hóa, lọc lỗi, tính delay_minutes, length_km -> MinIO Silver Parquet
    task_spark_silver_incidents = BashOperator(
        task_id='silver_clean_and_transform_incidents',
        bash_command=(
            'python /opt/airflow/spark/jobs/bronze_to_silver_incidents.py '
            '--latest-minio-batch'
        ),
    )

    # 3. Serving Staging: Nạp Parquet từ Silver vào PostgreSQL staging table
    task_load_incidents_postgres = BashOperator(
        task_id='load_incidents_silver_to_postgres',
        bash_command='python /opt/airflow/spark/jobs/load_incidents_to_postgres.py',
    )

    # Traffic Flow: collect corridor samples, transform to Silver, and load this run's batch.
    task_ingest_flow_bronze = BashOperator(
        task_id='publish_traffic_flow_to_kafka',
        bash_command='cd /opt/airflow && python collector/tomtom_collector.py',
    )

    task_drain_kafka_to_bronze = BashOperator(
        task_id='drain_kafka_batches_to_bronze',
        bash_command='cd /opt/airflow && python spark/jobs/kafka_to_bronze.py',
    )

    task_spark_silver_flow = BashOperator(
        task_id='silver_clean_traffic_flow',
        bash_command=(
            'cd /opt/airflow && python spark/jobs/bronze_to_silver.py '
            '--latest-minio-batch --output /tmp/traffic_flow_silver/{{ ts_nodash }}'
        ),
    )

    task_load_flow_postgres = BashOperator(
        task_id='load_flow_silver_to_postgres',
        bash_command=(
            'cd /opt/airflow && python spark/jobs/load_to_postgres.py '
            '/tmp/traffic_flow_silver/{{ ts_nodash }} --cleanup-after-load'
        ),
    )

    # Build both marts after their staging loads complete, avoiding concurrent dbt runs.
    task_dbt_run = BashOperator(
        task_id='dbt_run_gold_models',
        bash_command=(
            'cd /opt/airflow/dbt && dbt run --select '
            'dim_city dim_corridor dim_incident_type '
            'fact_traffic_incidents agg_hourly_incident_summary '
            'fact_traffic_flow_15min fact_hourly_traffic_summary'
        ),
    )

    task_dbt_test = BashOperator(
        task_id='dbt_test_gold_models',
        bash_command=(
            'cd /opt/airflow/dbt && dbt test --select '
            'dim_city dim_corridor dim_incident_type '
            'fact_traffic_incidents agg_hourly_incident_summary '
            'fact_traffic_flow_15min fact_hourly_traffic_summary'
        ),
    )

    [task_ingest_incidents_bronze, task_ingest_flow_bronze] >> task_drain_kafka_to_bronze

    (
        task_drain_kafka_to_bronze
        >> [task_spark_silver_incidents, task_spark_silver_flow]
    )

    task_spark_silver_incidents >> task_load_incidents_postgres
    task_spark_silver_flow >> task_load_flow_postgres
    [task_load_incidents_postgres, task_load_flow_postgres] >> task_dbt_run >> task_dbt_test

