from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, LongType, DoubleType, StringType
)

# ─────────────────────────────────────────
# Spark Session
# ─────────────────────────────────────────
spark = (
    SparkSession.builder \
    .master("spark://master:7077") \
    .appName("UberStreamingAggregates") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0") \
    .config("spark.driver.memory", "512m") \
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

import pandas as pd

# downgrade مؤقت بـ rename
pd.DataFrame.iteritems = pd.DataFrame.items

pdf_ward = pd.read_csv("/home/jupyter/notebook/BDST_Data/WARD.csv")
pdf_dep  = pd.read_csv("/home/jupyter/notebook/BDST_Data/DPMT.csv")

df_ward = spark.createDataFrame(pdf_ward)
df_dep  = spark.createDataFrame(pdf_dep)

ward_lookup = df_ward.select("WARD_ID", "WARD_NAME", "DEP_ID")
dep_lookup  = df_dep.select("DEP_ID", "DEP_NAME")


# ─────────────────────────────────────────
# Snowflake Connection Options
# ─────────────────────────────────────────
SF_OPTIONS = {
    "sfURL":       "https://fh41058.eu-central-2.aws.snowflakecomputing.com",
    "sfUser":      "elFadool",
    "sfPassword":  "Cloud@46546546",
    "sfWarehouse": "EHP_WH",
    "sfDatabase":  "EHP_DWH",
    "sfSchema":    "BED_STATUS",
}


# Kafka Schema
# ─────────────────────────────────────────
BED_SCHEMA = StructType([
    StructField("bsts_id",  IntegerType(), True),
    StructField("bed_id",   IntegerType(), True),
    StructField("ward_id",  IntegerType(), True),   # ← جديد
    StructField("pat_id",   DoubleType(),  True),
    StructField("status",   StringType(),  True),
    StructField("upd_at",   LongType(),    True),
    StructField("upd_by",   IntegerType(), True),
    StructField("resv_exp", LongType(),    True),
])
 
SOURCE_SCHEMA = StructType([
    StructField("table", StringType(), True),
])
 
PAYLOAD_SCHEMA = StructType([
    StructField("op",     StringType(),   True),
    StructField("before", BED_SCHEMA,    True),
    StructField("after",  BED_SCHEMA,    True),
    StructField("source", SOURCE_SCHEMA, True),
])
 
MESSAGE_SCHEMA = StructType([
    StructField("payload", PAYLOAD_SCHEMA, True),
])

# Read from Kafka earliest , latest
# ─────────────────────────────────────────
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka1:19092") \
    .option("subscribe", "bed_status_topic") \
    .option("startingOffsets", "latest") \
    .load()

# ─────────────────────────────────────────
# Parse + Flatten
# ─────────────────────────────────────────
parsed = raw_stream.select(
    F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("msg"),
    F.col("timestamp").alias("kafka_timestamp")
).select(
    F.col("msg.payload.op").alias("op"),
    F.col("msg.payload.source.table").alias("source_table"),
    F.when(F.col("msg.payload.op") == "d", F.col("msg.payload.before"))
     .otherwise(F.col("msg.payload.after")).alias("row"),
    F.col("kafka_timestamp")
).select(
    F.regexp_replace("source_table", "bed_status_", "").alias("hospital_name"),
    F.col("op"),
    F.col("kafka_timestamp"),
    F.col("row.bsts_id").alias("bsts_id"),
    F.col("row.bed_id").alias("bed_id"),
    F.col("row.ward_id").alias("ward_id"),
    F.col("row.pat_id").alias("pat_id"),
    F.col("row.status").alias("status"),
    (F.col("row.upd_at")   / 1000).cast("timestamp").alias("upd_at"),
    F.col("row.upd_by").alias("upd_by"),
    (F.col("row.resv_exp") / 1000).cast("timestamp").alias("resv_exp"),
)

# ─────────────────────────────────────────
# Join مع ward و department
# bed_id -> WARD_ID -> DEP_ID -> DEP_NAME
# ─────────────────────────────────────────
enriched = parsed \
    .join(F.broadcast(ward_lookup), parsed.ward_id == ward_lookup.WARD_ID, "left") \
    .join(F.broadcast(dep_lookup),  ward_lookup.DEP_ID == dep_lookup.DEP_ID, "left") \
    .select(
        "hospital_name", "op", "kafka_timestamp",
        "bsts_id", "bed_id", parsed.ward_id, "pat_id", "status",
        "upd_at", "upd_by", "resv_exp",
        F.col("WARD_NAME").alias("ward_name"),
        F.col("DEP_NAME").alias("department_name"),
    )

# ─────────────────────────────────────────
# Table 1: ROW_BED_STATUS — append كل row إلى Snowflake
# ─────────────────────────────────────────
def write_row_bed_status(batch_df, batch_id):
    batch_df.select(
        "bsts_id", "hospital_name", "department_name", "ward_name",
        "bed_id", "pat_id", "status", "upd_at", "upd_by", "resv_exp"
    ).withColumnRenamed("hospital_name",   "HOSPITAL_NAME") \
     .withColumnRenamed("department_name", "DEPARTMENT_NAME") \
     .withColumnRenamed("ward_name",       "WARD_NAME") \
     .withColumnRenamed("bsts_id",         "BSTS_ID") \
     .withColumnRenamed("bed_id",          "BED_ID") \
     .withColumnRenamed("pat_id",          "PAT_ID") \
     .withColumnRenamed("status",          "STATUS") \
     .withColumnRenamed("upd_at",          "UPD_AT") \
     .withColumnRenamed("upd_by",          "UPD_BY") \
     .withColumnRenamed("resv_exp",        "RESV_EXP") \
     .write \
     .format("net.snowflake.spark.snowflake") \
     .options(**SF_OPTIONS) \
     .option("dbtable", "ROW_BED_STATUS") \
     .mode("append") \
     .save()

# ─────────────────────────────────────────
# Table 2: CURRENT_BED_STATUS — upsert (MERGE) آخر status لكل bed
# ─────────────────────────────────────────
def write_bed_current_status(batch_df, batch_id):
    import snowflake.connector

    # خد آخر row لكل (hospital_name, bed_id) في الـ batch
    latest = batch_df.groupBy("hospital_name", "bed_id") \
        .agg(
            F.last("department_name").alias("department_name"),
            F.last("ward_name").alias("ward_name"),
            F.last("status").alias("current_status"),
            F.last("upd_at").alias("upd_at"),
            F.last("resv_exp").alias("resv_exp"),
        )

    # اكتب في staging table مؤقتة في Snowflake
    latest.withColumnRenamed("hospital_name",   "HOSPITAL_NAME") \
          .withColumnRenamed("department_name", "DEPARTMENT_NAME") \
          .withColumnRenamed("ward_name",       "WARD_NAME") \
          .withColumnRenamed("bed_id",          "BED_ID") \
          .withColumnRenamed("current_status",  "CURRENT_STATUS") \
          .withColumnRenamed("upd_at",          "UPD_AT") \
          .withColumnRenamed("resv_exp",        "RESV_EXP") \
          .write \
          .format("net.snowflake.spark.snowflake") \
          .options(**SF_OPTIONS) \
          .option("dbtable", "CURRENT_BED_STATUS_STAGE") \
          .mode("overwrite") \
          .save()

    # MERGE من الـ staging إلى الـ target
    conn = snowflake.connector.connect(
        account   = "fh41058.eu-central-2.aws",
        user      = "elFadool",
        password  = "Cloud@46546546",
        warehouse = "EHP_WH",
        database  = "EHP_DWH",
        schema    = "BED_STATUS",
    )
    try:
        cur = conn.cursor()
        cur.execute("""
            MERGE INTO CURRENT_BED_STATUS AS tgt
            USING CURRENT_BED_STATUS_STAGE AS src
                ON tgt.HOSPITAL_NAME = src.HOSPITAL_NAME
               AND tgt.BED_ID        = src.BED_ID
            WHEN MATCHED THEN UPDATE SET
                tgt.DEPARTMENT_NAME = src.DEPARTMENT_NAME,
                tgt.WARD_NAME       = src.WARD_NAME,
                tgt.CURRENT_STATUS  = src.CURRENT_STATUS,
                tgt.UPD_AT          = src.UPD_AT,
                tgt.RESV_EXP        = src.RESV_EXP
            WHEN NOT MATCHED THEN INSERT (
                HOSPITAL_NAME, DEPARTMENT_NAME, WARD_NAME,
                BED_ID, CURRENT_STATUS, UPD_AT, RESV_EXP
            ) VALUES (
                src.HOSPITAL_NAME, src.DEPARTMENT_NAME, src.WARD_NAME,
                src.BED_ID, src.CURRENT_STATUS, src.UPD_AT, src.RESV_EXP
            );
        """)
        cur.execute("DROP TABLE IF EXISTS CURRENT_BED_STATUS_STAGE;")
        cur.close()
    finally:
        conn.close()


row_bed_status_query = enriched.writeStream \
    .foreachBatch(write_row_bed_status) \
    .trigger(processingTime="60 seconds") \
    .start()
 
 
bed_current_status_query = enriched.writeStream \
    .foreachBatch(write_bed_current_status) \
    .option("checkpointLocation", "/tmp/checkpoint/bed_current_status") \
    .trigger(processingTime="60 seconds") \
    .start()

row_bed_status_query.awaitTermination()
bed_current_status_query.awaitTermination()
