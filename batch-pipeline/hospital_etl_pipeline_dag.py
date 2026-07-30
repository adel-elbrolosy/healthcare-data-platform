"""
DAG: hospital_etl_pipeline
Orchestrates the hospital data-warehouse pipeline in three stages,
each run as a Spark application via SparkSubmitOperator:

    1) postgres_to_s3_bronze.py        (Postgres -> S3 bronze)
    2) s3_bronze_to_s3_silver.py       (S3 bronze -> S3 silver)
    3) s3_silver_to_snowflake_gold.py  (S3 silver -> Snowflake gold)

Each task depends on the previous one finishing successfully.

Deploy: copy this file into your Airflow `dags/` folder, and copy the
`scripts/` folder (referenced below via SPARK_SCRIPTS_DIR) to a path
reachable by the Spark cluster/workers, e.g. `/opt/airflow/dags/scripts/`.

Make sure the `spark_default` connection in Airflow points at your
Spark master (e.g. spark://spark-master:7077, yarn, or local[*]).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# =========================
# CONFIG
# =========================
SPARK_SCRIPTS_DIR = "/opt/airflow/dags/scripts"
SPARK_CONN_ID = "spark_default"

# Packages needed per job (mirrors what each notebook configured via
# spark.jars.packages, provided here via --packages instead)
BRONZE_PACKAGES = "org.postgresql:postgresql:42.7.3,org.apache.hadoop:hadoop-aws:3.3.4"
SILVER_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4"
GOLD_PACKAGES = (
    "net.snowflake:spark-snowflake_2.12:3.1.1,"
    "net.snowflake:snowflake-jdbc:3.16.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="hospital_etl_pipeline",
    description="Bronze -> Silver -> Gold hospital data pipeline (Postgres -> S3 -> Snowflake)",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["hospital", "etl", "spark"],
) as dag:

    bronze_task = SparkSubmitOperator(
        task_id="frompostgrestos3",
        application=f"{SPARK_SCRIPTS_DIR}/postgres_to_s3_bronze.py",
        conn_id=SPARK_CONN_ID,
        name="postgres_to_s3_bronze",
        packages=BRONZE_PACKAGES,
        conf={
            "spark.driver.memory": "4g",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        },
        verbose=False,
    )

    silver_task = SparkSubmitOperator(
        task_id="bronzetosilvers3",
        application=f"{SPARK_SCRIPTS_DIR}/s3_bronze_to_s3_silver.py",
        conn_id=SPARK_CONN_ID,
        name="s3_bronze_to_s3_silver",
        packages=SILVER_PACKAGES,
        conf={
            "spark.driver.memory": "4g",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        },
        verbose=False,
    )

    gold_task = SparkSubmitOperator(
        task_id="silvertosnowflake",
        application=f"{SPARK_SCRIPTS_DIR}/s3_silver_to_snowflake_gold.py",
        conn_id=SPARK_CONN_ID,
        name="s3_silver_to_snowflake_gold",
        packages=GOLD_PACKAGES,
        conf={
            "spark.driver.memory": "4g",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        },
        verbose=False,
    )

    bronze_task >> silver_task >> gold_task
