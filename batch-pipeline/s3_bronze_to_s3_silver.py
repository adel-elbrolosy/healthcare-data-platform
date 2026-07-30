#!/usr/bin/env python
# coding: utf-8
"""
Silver Layer: S3 (bronze) -> S3 (silver)
Reads each table's Parquet files from every hospital's bronze folder,
unions them together, tags them with hospital_id / ingestion_time,
and writes a single consolidated table into the silver layer.
"""

import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

# =========================
# AWS CREDENTIALS
# =========================
aws_access_key_id = os.getenv("AWS_ACCESS_KEY_ID")
aws_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY")
aws_session_token = os.getenv("AWS_SESSION_TOKEN")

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
# SPARK SESSION
# =========================
spark = (
    SparkSession.builder
    .appName("HospitalSilverLayer")
    .config("spark.jars.packages",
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
# PATHS & TABLE LIST
# =========================
base_path = "s3a://ehp-hospitals-project-v1-1/bronze/"
silver_path = "s3a://ehp-hospitals-project-v1-1/silver/"

hospitals = ["Hospital_1", "Hospital_2", "Hospital_3", "Hospital_4"]

table_folders = [
    "admission",
    "allergy",
    "patient",
    "patient_allegry",
    "insurance",
    "appointment",
    "visit",
    "diagnosis",
    "visit_diagnosis",
    "treatment",
    "treatment_meds",
    "icu_vitals",
    "doctor",
    "medicial_team",
    "team_members",
    "department",
    "staff",
    "rooms",
    "equipment",
    "ward",
    "beds",
    "bed_status",
    "bed_logs",
    "medicine",
    "inventory",
    "dispensing",
    "supply",
    "bill",
    "medicine_bill",
    "payment",
    "insurance_claim",
    "vendor",
    "vendor_payment",
    "ambulance",
    "dispatch_request",
]

# =========================
# SILVER PIPELINE
# =========================
for table in table_folders:

    print(f"\nProcessing table: {table}")

    dfs = []

    for hospital in hospitals:

        hospital_id = int(hospital.split("_")[1])
        path = f"{base_path}{hospital}/{table}/*.parquet"

        try:
            df = spark.read.parquet(path)

            df = df.withColumn("hospital_id", F.lit(hospital_id)) \
                   .withColumn("ingestion_time", F.current_timestamp())

            dfs.append(df)
            print(f"Read: {hospital}/{table}")

        except Exception as e:
            print(f"Skipping {hospital}/{table}: {e}")

    if dfs:
        final_df = dfs[0]
        for d in dfs[1:]:
            final_df = final_df.unionByName(d, allowMissingColumns=True)

        (
            final_df.write
            .mode("overwrite")
            .parquet(f"{silver_path}{table}/")
        )

        print(f"Written Silver table: {table}")

    else:
        print(f"No data found for table: {table}")

print("\nAll ETL pipelines finished execution (Silver).")

spark.stop()
