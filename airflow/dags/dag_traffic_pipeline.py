from datetime import datetime, timedelta
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator

_DAGS_DIR = str(Path(__file__).resolve().parent)
if _DAGS_DIR not in sys.path:
    sys.path.insert(0, _DAGS_DIR)

try:
    from airflow.dags.schedule_utils import (
        should_collect_incidents,
        should_collect_traffic_flow,
        should_run_daily_retention,
    )
except ImportError:
    from schedule_utils import (
        should_collect_incidents,
        should_collect_traffic_flow,
        should_run_daily_retention,
    )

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
    description='Automated Tier-1 multi-city incidents, Hanoi flow, city sync, dbt, and retention',
    schedule_interval='*/5 * * * *',  # Every 5 minutes with Day/Night adaptive gating
    catchup=False,
    max_active_runs=1,
    tags=['traffic', 'multi-city', 'realtime', 'lakehouse', 'elt'],
) as dag:

    # 1. Incidents branch (Tier 1 cities): 5 min daytime, 30 min overnight (00:00-04:59 VN).
    task_check_incidents_schedule = ShortCircuitOperator(
        task_id='should_collect_incidents',
        python_callable=should_collect_incidents,
        ignore_downstream_trigger_rules=False,
    )

    task_ingest_incidents_bronze = BashOperator(
        task_id='publish_multi_city_incidents_to_kafka',
        bash_command='python /opt/airflow/collector/multi_city_collector.py',
    )

    task_spark_silver_incidents = BashOperator(
        task_id='silver_clean_and_transform_incidents',
        bash_command=(
            'python /opt/airflow/spark/jobs/bronze_to_silver_incidents.py '
            '--latest-minio-batch'
        ),
    )

    task_load_incidents_postgres = BashOperator(
        task_id='load_incidents_silver_to_postgres',
        bash_command='python /opt/airflow/spark/jobs/load_incidents_to_postgres.py',
    )

    # 2. Traffic Flow branch (12 Hanoi corridor points): 15 min daytime, 30 min overnight.
    task_check_flow_schedule = ShortCircuitOperator(
        task_id='should_collect_traffic_flow',
        python_callable=should_collect_traffic_flow,
        ignore_downstream_trigger_rules=False,
    )

    task_ingest_flow_bronze = BashOperator(
        task_id='publish_traffic_flow_to_kafka',
        bash_command='cd /opt/airflow && python collector/tomtom_collector.py',
    )

    task_drain_kafka_to_bronze = BashOperator(
        task_id='drain_kafka_batches_to_bronze',
        bash_command='cd /opt/airflow && python spark/jobs/kafka_to_bronze.py',
        trigger_rule='none_failed_min_one_success',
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

    # 3. Single-source city sync + Gold dbt build & tests.
    task_sync_cities = BashOperator(
        task_id='sync_cities_catalog',
        bash_command='python /opt/airflow/config/sync_cities.py',
        trigger_rule='none_failed_min_one_success',
    )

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

    # 4. Daily rolling retention pruning at 03:00 AM VN.
    task_check_retention_schedule = ShortCircuitOperator(
        task_id='should_run_daily_retention',
        python_callable=should_run_daily_retention,
        ignore_downstream_trigger_rules=False,
    )

    task_prune_old_snapshots = BashOperator(
        task_id='prune_old_traffic_snapshots',
        bash_command='python /opt/airflow/spark/jobs/prune_old_snapshots.py',
    )

    task_check_incidents_schedule >> task_ingest_incidents_bronze
    task_check_flow_schedule >> task_ingest_flow_bronze
    [task_ingest_incidents_bronze, task_ingest_flow_bronze] >> task_drain_kafka_to_bronze

    [task_drain_kafka_to_bronze, task_ingest_incidents_bronze] >> task_spark_silver_incidents >> task_load_incidents_postgres
    [task_drain_kafka_to_bronze, task_ingest_flow_bronze] >> task_spark_silver_flow >> task_load_flow_postgres
    [task_load_incidents_postgres, task_load_flow_postgres] >> task_sync_cities >> task_dbt_run >> task_dbt_test
    task_dbt_test >> task_check_retention_schedule >> task_prune_old_snapshots
