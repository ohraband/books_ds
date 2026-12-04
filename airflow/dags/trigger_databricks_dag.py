from airflow.sdk import DAG
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from produce_books_data_databricks_assets import books_asset, ratings_asset

with DAG(
    dag_id="trigger_databricks_workflow_dag",
    schedule=(books_asset & ratings_asset)
):
    run_databricks_workflow = DatabricksRunNowOperator(
        task_id="run_databricks_workflow",
        databricks_conn_id="databricks_conn",
        job_id="28792556138718"
    )