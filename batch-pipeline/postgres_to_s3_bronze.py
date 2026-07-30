#!/usr/bin/env python
# coding: utf-8
"""
Bronze Layer: Postgres -> S3
Reads every table from each hospital's Postgres database and writes it
as Parquet into the S3 bronze layer.
"""

import os
import boto3
import psycopg2
from pyspark.sql import SparkSession

# =========================
# AWS CREDENTIALS
# =========================

aws_access_key_id = os.getenv("AWS_ACCESS_KEY_ID")
aws_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY")
aws_session_token = os.getenv("AWS_SESSION_TOKEN")

# Write to ~/.aws/credentials so boto3 can also use them
aws_dir = os.path.expanduser("~/.aws")
os.makedirs(aws_dir, exist_ok=True)

credentials_content = f"""[default]
aws_access_key_id={aws_access_key_id}
aws_secret_access_key={aws_secret_access_key}
aws_session_token={aws_session_token}
"""

with open(os.path.expanduser("~/.aws/credentials"), "w") as f:
    f.write(credentials_content)

print("AWS credentials written to ~/.aws/credentials")

# =========================
# POSTGRES CONFIG
# =========================
postgres_user     = "postgres"
postgres_password = "Mohamed@user11"
postgres_port     = "5432"
postgres_host     = "host.docker.internal"

jdbc_properties = {
    "user": postgres_user,
    "password": postgres_password,
    "driver": "org.postgresql.Driver",
}

hospitals = {
    "hospital_1": "hospital_cairo_1",
    "hospital_2": "hospital_cairo_2",
    "hospital_3": "hospital_cairo_3",
}

bucket_name = "ehp-hospitals-project-v1-7"

# =========================
# SPARK SESSION
# =========================
spark = (
    SparkSession.builder
    .appName("HospitalBronzeLayer")
    .config("spark.jars.packages",
            "org.postgresql:postgresql:42.7.3,"
            "org.apache.hadoop:hadoop-aws:3.3.4")
    .config("spark.driver.memory", "4g")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.maximum", "100")
    .config("spark.hadoop.fs.s3a.directory.marker.retention", "keep")
    .config("spark.hadoop.fs.s3a.create.directory.marker.enabled", "false")
    .master("local[*]")
    .getOrCreate()
)

print("Spark session created:", spark.version)

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.access.key",    aws_access_key_id)
hadoop_conf.set("fs.s3a.secret.key",    aws_secret_access_key)
hadoop_conf.set("fs.s3a.session.token", aws_session_token)

print("AWS credentials injected into Spark Hadoop config")

# =========================
# ENSURE BUCKET EXISTS
# =========================
try:
    s3_client = boto3.client("s3")
    s3_client.head_bucket(Bucket=bucket_name)
    print(f"S3 Bucket '{bucket_name}' already exists.")
except Exception:
    print(f"Creating S3 Bucket '{bucket_name}'...")
    s3_client.create_bucket(Bucket=bucket_name)


def get_tables(database_name):
    conn = psycopg2.connect(
        host=postgres_host,
        port=postgres_port,
        database=database_name,
        user=postgres_user,
        password=postgres_password,
    )
    cur = conn.cursor()
    cur.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema='public'
          AND table_type='BASE TABLE'
        ORDER BY table_name
        """
    )
    tables = [row[0] for row in cur.fetchall()]
    cur.close()
    conn.close()
    return tables


# =========================
# BRONZE PIPELINE
# =========================
for hospital_folder, database_name in hospitals.items():

    print("=" * 60)
    print(f"Processing Folder: {hospital_folder} from DB: {database_name}")
    print("=" * 60)

    try:
        tables = get_tables(database_name)
        print(f"Found {len(tables)} tables to ingest.")
    except Exception as e:
        print(f"Failed to fetch metadata for database {database_name}: {str(e)}")
        continue

    jdbc_url = f"jdbc:postgresql://{postgres_host}:{postgres_port}/{database_name}"

    for table_name in tables:
        try:
            print(f"-> Loading {table_name} into Spark dataframe...")

            df = spark.read.jdbc(
                url=jdbc_url,
                table=table_name,
                properties=jdbc_properties,
            )

            output_path = f"s3a://{bucket_name}/bronze/{hospital_folder}/{table_name}"
            print(f"-> Writing {table_name} to Parquet at {output_path}...")

            df.write.mode("overwrite").parquet(output_path)

            print(f"   Successfully loaded {table_name}")

        except Exception as e:
            print(f"   Failed loading table {table_name}")
            print(f"     Error Details: {str(e)}")

print("\nAll ETL pipelines finished execution (Bronze).")

spark.stop()
