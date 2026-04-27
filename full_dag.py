from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.operators.empty import EmptyOperator
# DAG default Parameters
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 12),
    'email': ['[EMAIL_ADDRESS]'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

project_id = 'bwai-jkt-2025-459408'
dataset_id = 'staging_dataset'
transformed_dataset_id = 'transformed_dataset'
reporting_dataset_id = 'reporting_dataset'
source_table = f'{project_id}.{dataset_id}.global_health_data'
countries = ['Indonesia', 'China', 'Japan', 'USA', 'UK', 'Russia', 'Nigeria']

with DAG(
    dag_id='load_transform_reporting',
    default_args=default_args,
    description='Load GCS from CSV to Bigquery',
    schedule=None,
    start_date=datetime(2026, 4, 12),
    catchup=False,
    tags=['gcs', 'bigquery', 'csv'],
) as dag:

    # TASK 1:Check if object exsit in GCS
    check_object_exists = GCSObjectExistenceSensor(
        task_id='check_if_exists',
        bucket='bucket-global-health',
        object='global_health_data.csv',
        timeout=300,
        google_cloud_conn_id='google_cloud_default',
        mode='poke',
        poke_interval=10,
    )

    # TASK 2: Load CSV from GCS to BigQuery
    load_csv_to_bigquery = GCSToBigQueryOperator(
        task_id='load_csv_to_bq',
        bucket='bucket-global-health',
        source_objects=['global_health_data.csv'],
        destination_project_dataset_table=source_table,
        source_format='CSV',
        gcp_conn_id='google_cloud_default',
        allow_jagged_rows=True,
        ignore_unknown_values=True,
        write_disposition='WRITE_TRUNCATE',
        skip_leading_rows=1,
        field_delimiter=',',
        autodetect=True,
    )

    # TASK 3: Transform data in BigQuery (Create country-spesific table)
    create_table_tasks = []
    create_view_tasks = []

    for country in countries:
        CREATE_TABLE_QUERY = f"""
			CREATE OR REPLACE TABLE `{project_id}.{transformed_dataset_id}.{country}_table` AS
			SELECT * FROM `{source_table}` WHERE Country = '{country}';
		"""

        create_table_task = BigQueryInsertJobOperator(
            task_id=f'create_view_{country.lower()}_view',
            configuration={
                'query': {
                    'query': CREATE_TABLE_QUERY,
                    'useLegacySql': False,
                }
            },
            gcp_conn_id='google_cloud_default',
        )

        # TASK 4: Create a view table
        transformed_source_table = f'{project_id}.{transformed_dataset_id}.{country}_view'
        CREATE_VIEW_QUERY = f"""
			CREATE OR REPLACE VIEW `{project_id}.{reporting_dataset_id}.{country}_view` AS
			SELECT
				`Year` AS `year`,
				`Disease Name` AS `disease_name`,
				`Disease Category` AS `disease_category`,
				`Prevalence Rate` AS `prevalence_rate`,
				`Incidence Rate` AS `incidence_rate`
			FROM `{transformed_source_table}` 
			WHERE `Availability of Vaccines Treatment` = False;
		"""

        create_view_task = BigQueryInsertJobOperator(
            task_id=f'create_view_{country.lower()}_table',
            configuration={
                'query': {
                    'query': CREATE_VIEW_QUERY,
                    'useLegacySql': False,
                }
            }
        )

        create_table_task.set_upstream(load_csv_to_bigquery)
        create_view_task.set_upstream(create_table_task)

        create_table_tasks.append(create_table_task)
        create_view_tasks.append(create_view_task)

    success_task = EmptyOperator(task_id='success_task')
    # define task dependency
    check_object_exists >> load_csv_to_bigquery
    for create_task_table, create_task_view in zip(create_table_tasks, create_view_tasks):
        create_task_table >> create_task_view >> success_task
