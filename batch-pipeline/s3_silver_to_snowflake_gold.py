#!/usr/bin/env python
# coding: utf-8
"""
Gold Layer: S3 (silver) -> Snowflake
Builds the star-schema dimension and fact tables (Dim_Date, Dim_Time,
Dim_Patient, Dim_Hospital, Dim_Department, Dim_Doctor, Dim_Ward, Dim_Bed,
Dim_Diagnosis, Dim_Treatment, Dim_Medicine, Dim_Ambulance, Fact_Admissions,
Fact_Visit, Fact_Treatment_Meds, Fact_Emergency) from the silver layer and
loads them into the Snowflake GOLD schema.
"""

from pyspark.sql import SparkSession, Window
import pyspark.sql.functions as F
from pyspark.sql.types import (
    DateType, IntegerType, LongType, BooleanType,
    StringType, DecimalType, ShortType
)
import os
import datetime
import psycopg2
import boto3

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

print("✓ AWS credentials written to ~/.aws/credentials")
print("File exists:", os.path.exists(os.path.expanduser("~/.aws/credentials")))

os.environ["SF_PASSWORD"] = "Cloud@46546546"

SF_PASSWORD = os.getenv("SF_PASSWORD")
print(SF_PASSWORD)

# =========================
# 2. SNOWFLAKE CONFIG
# =========================
SF_OPTIONS = {
    "sfURL": "fh41058.eu-central-2.aws.snowflakecomputing.com",
    "sfUser": "elFadool",
    "sfPassword": SF_PASSWORD,
    "sfDatabase": "EHP_DWH",
    "sfSchema": "GOLD",
    "sfWarehouse": "EHP_WH",
    "sfRole": "EHP_ROLE"
}

packages = [
    "net.snowflake:spark-snowflake_2.12:3.1.1",
    "net.snowflake:snowflake-jdbc:3.16.1",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
]

spark = (
    SparkSession.builder
    .appName("HospitalGoldLayer")
    .config("spark.jars.packages", ",".join(packages))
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
spark.sparkContext.setLogLevel("WARN")
print("✓ Spark session created:", spark.version)


# This is the critical step that was missing before.
# Spark's S3A connector needs credentials in its own Hadoop config,
# not just in ~/.aws/credentials (which only boto3 reads).

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.access.key",    aws_access_key_id)
hadoop_conf.set("fs.s3a.secret.key",    aws_secret_access_key)
hadoop_conf.set("fs.s3a.session.token", aws_session_token)

print("✓ AWS credentials injected into Spark Hadoop config")

silver_path = "s3a://ehp-hospitals-project-v1-1/silver/"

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
    "dispatch_request"
]


# # Dim Time

import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, TimestampType


def build_dim_time():
    """
    Generate a static 24-hour time dimension down to the second granularity.
    time_sk uses HHmmss integer format for fast range-based joins.
    """
    # 1. Generate all 86,400 seconds in a day locally
    time_rows = []
    # Arbitrary date just to use timedelta
    base_time = datetime.datetime(2000, 1, 1, 0, 0, 0)

    for s in range(86400):
        current_time = base_time + datetime.timedelta(seconds=s)
        # Extract hour, minute, second
        time_rows.append((
            current_time.strftime("%H:%M:%S"),
            current_time.hour,
            current_time.minute,
            current_time.second
        ))

    # 2. Build the PySpark DataFrame
    schema = ["full_time", "hour", "minute", "second"]

    dim_time = (spark.createDataFrame(time_rows, schema)
                # Surrogate key: HHmmss integer (e.g., 14:30:15 -> 143015)
                .withColumn("time_sk", F.date_format(F.to_timestamp("full_time", "HH:mm:ss"), "HHmmss").cast(IntegerType()))
                # Am/Pm Indicators
                .withColumn("am_pm", F.when(F.col("hour") >= 12, "PM").otherwise("AM"))
                # 12-Hour clock conversion
                .withColumn("hour_12", F.when(F.col("hour") == 0, 12)
                                        .when(F.col("hour") > 12, F.col("hour") - 12)
                                        .otherwise(F.col("hour")))
                # Time of day buckets (Standard business logic example)
                .withColumn("time_of_day", F.when((F.col("hour") >= 5) & (F.col("hour") < 12), "Morning")
                            .when((F.col("hour") >= 12) & (F.col("hour") < 17), "Afternoon")
                            .when((F.col("hour") >= 17) & (F.col("hour") < 21), "Evening")
                            .otherwise("Night"))
                # Reorder columns to put the SK first
                .select("time_sk", "full_time", "hour", "minute", "second", "hour_12", "am_pm", "time_of_day"))

    return dim_time


dim_time = build_dim_time()
print(f"  DIM_TIME          : {dim_time.count():>8,} rows")

# # Dim Date

def build_dim_date(start: str = "2015-01-01", end: str = "2030-12-31"):
    """
    Generate a contiguous calendar dimension.
    date_sk uses yyyyMMdd integer format for fast range-based joins.
    """
    start_dt = datetime.date.fromisoformat(start)
    end_dt = datetime.date.fromisoformat(end)
    date_rows = []
    current = start_dt
    while current <= end_dt:
        date_rows.append((current,))
        current += datetime.timedelta(days=1)

    dim_date = (spark.createDataFrame(date_rows, ["full_date"])
                     .withColumn("full_date", F.col("full_date").cast(DateType()))
                # Surrogate key: yyyyMMdd integer
                     .withColumn("date_sk",  F.date_format("full_date", "yyyyMMdd").cast(IntegerType()))
                     .withColumn("year",     F.year("full_date"))
                     .withColumn("quarter",  F.quarter("full_date"))
                     .withColumn("month",    F.month("full_date"))
                     .withColumn("day",      F.dayofmonth("full_date"))
                     .select("date_sk", "full_date", "year", "quarter", "month", "day"))
    return dim_date


dim_date = build_dim_date()
print(f"  DIM_DATE          : {dim_date.count():>8,} rows")

# # Read Silver Layer from S3
# 

# =========================
# READ ALL SILVER TABLES
# =========================
silver_dfs = {}

for table in table_folders:
    try:
        silver_dfs[table] = spark.read.parquet(f"{silver_path}{table}/")
        print(f"✅ Loaded: {table}")
    except Exception as e:
        print(f"⚠️ Skipping {table}: {e}")

print(f"\n🎯 Total tables loaded: {len(silver_dfs)}")


# # Dim Patient

dim_patient = (
    silver_dfs["patient"]

    # عمل مفتاح مركب للـ Patient ID مدمج مع الـ Hospital ID
    # بافتراض أن اسم العمود الأصلي في الجدول هو "patient_id" و "hospital_id"
    .withColumn("composite_patient_id",
                F.concat_ws("-", F.col("patient_id"), F.col("hospital_id")))

    # Derived age as of today
    .withColumn("age",
                F.floor(F.datediff(F.current_date(), F.col("date_of_birth")) / 365))

    # Age banding for analytics
    .withColumn("age_group",
                F.when(F.col("age") < 18,  "Child")
                .when(F.col("age") < 35,  "Young Adult")
                .when(F.col("age") < 60,  "Adult")
                .otherwise("Senior"))

    # SCD2 validity window — full refresh: all rows are "current"
    .withColumn("row_eff_dt", F.current_date())
    .withColumn("row_exp_dt", F.lit("9999-12-31").cast(DateType()))
    .withColumn("is_current", F.lit(True))

    # Surrogate key (monotonically_increasing_id gives unique int64)
    .withColumn("patient_sk",
                F.monotonically_increasing_id().cast(IntegerType()))

    .select(
        F.col("patient_sk"),
        # <--- المفتاح الجديد هنا كـ Business Key
        F.col("composite_patient_id").alias("comp_patient_id"),
        F.col("national_id_number").alias("national_id"),
        # <--- المفتاح الأصلي (غير مستخدم في الـ DWH كـ Business Key)
        "patient_id",
        "first_name",
        "last_name",
        "middle_name",
        F.col("gender_code").alias("gender_cd"),
        # F.lit(None).cast(IntegerType()).alias("city_sk"),  # placeholder للـ City Dim
        "age",
        "age_group",
        "blood_type",
        "row_eff_dt",
        "row_exp_dt",
        "is_current"
    )
)

print(f"  DIM_PATIENT       : {dim_patient.count():>8,} rows")

dim_patient.limit(10).toPandas()

dim_patient.printSchema()

# # Dim Hospital
# 

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, BooleanType

ward_beds_df = silver_dfs['ward'].groupBy("hospital_id").agg(
    F.sum(
        F.when(F.col("ward_type_code") == "ICU", F.col("total_beds"))
         .otherwise(0)
    ).alias("icu_beds_capacity"),
    F.sum(
        F.when(F.col("ward_type_code") == "ER", F.col("total_beds"))
         .otherwise(0)
    ).alias("er_beds_capacity")
)

dim_hospital = spark.createDataFrame([
    (1, 1),
    (2, 2),
    (3, 3),
    (4, 4),
], ["hospital_sk", "hospital_id"]).join(
    silver_dfs['beds'].groupBy("hospital_id").agg(F.count("*").alias("total_beds_capacity")),
    on="hospital_id",
    how="left"
).join(
    ward_beds_df,
    on="hospital_id",
    how="left"
)

print(f"DIM_HOSPITAL: {dim_hospital.count():,} rows")


dim_hospital.limit(10).toPandas()


dim_hospital.printSchema()


# # Dim Department
# 

dim_department = (
    silver_dfs["department"]
    .withColumn("composite_department_id",
                F.concat_ws("-", F.col("department_id"), F.col("hospital_id")))
    .withColumn("department_sk",
                F.monotonically_increasing_id().cast(IntegerType()))
    .join(dim_hospital, on="hospital_id", how='inner')
    .select(
        "department_sk",
        "hospital_sk",
        F.col("composite_department_id"),
        'department_id',
        F.col("department_name").alias("dep_name"),
        F.col("department_type_code").alias("dep_type"),
    )
)

print(f"  DIM_Department    : {dim_department.count():>8,} rows")


dim_department.limit(10).toPandas()


# # Dim Doctor
# 

dim_doctor = (
    silver_dfs["doctor"]
    .withColumn("composite_doctor_id",
                F.concat_ws("-", F.col("doctor_id"), F.col("hospital_id")))
    .withColumn("row_eff_dt", F.current_date())
    .withColumn("row_exp_dt", F.lit("9999-12-31").cast(DateType()))
    .withColumn("is_current",  F.lit(True))
    .withColumn("doctor_sk",
                F.monotonically_increasing_id().cast(IntegerType()))
    .join(
        dim_department.select('department_sk', 'composite_department_id'),
        F.concat_ws('-', F.col('department_id'), F.col('hospital_id')) == F.col('composite_department_id'),
        'inner'
    )
    .select(
        "doctor_sk",
        F.col("composite_doctor_id").alias("comp_doctor_id"),
        'doctor_id',
        "first_name",
        "last_name",
        'department_sk',
        F.col("gender_code").alias("gender_cd"),
        F.col("specialty_code").alias("specialty_cd"),
        F.col("status_code").alias("status_cd")
    )
)

print(f"  DIM_DOCTOR        : {dim_doctor.count():>8,} rows")


dim_doctor.limit(10).toPandas()


# # Dim Ward

dim_ward = silver_dfs["ward"].withColumn("composite_ward_id",
                                     F.concat_ws("-", F.col("ward_id"), F.col("hospital_id"))) \
    .withColumn("is_icu", F.col("ward_type_code").isin("ICU", "icu")) \
    .withColumn("is_emergency", F.col("ward_type_code").isin("EMR", "emr", "ER", "er", "EMG")) \
    .withColumn("is_maternity", F.col("ward_type_code").isin("MTN", "mtn", "MAT", "mat", "OBS")) \
    .withColumn("ward_sk", F.monotonically_increasing_id().cast(IntegerType())) \
    .join(
    dim_department.select("department_sk", "composite_department_id"),
    F.concat_ws(
        "-",
        F.col("department_id"),
        F.col("hospital_id")
    ) == F.col("composite_department_id"),
    "inner"
) \
    .select(
        "ward_sk", "composite_ward_id", "ward_id", "ward_name", "ward_type_code",
        F.col("is_icu").cast(BooleanType()),
        F.col("is_emergency").cast(BooleanType()),
        "total_beds", "department_sk","hospital_id"
)

print(f"  DIM_WARD      : {dim_ward.count():>8,} rows")

dim_ward.show()

# # Dim Bed

dim_bed = silver_dfs["beds"].alias("b").withColumn("composite_bed_id",
                                              F.concat_ws("-", F.col("bed_id"), F.col("hospital_id")))\
    .withColumn("bed_sk", F.monotonically_increasing_id().cast(IntegerType())) \
.join(
    dim_ward.select("ward_sk", "composite_ward_id"),
    F.concat_ws("-", F.col("b.ward_id"), F.col("b.hospital_id")) == F.col("composite_ward_id"),
    "inner"
) \
    .select(
    "bed_sk",
        F.col("b.bed_id").cast(IntegerType()),
        F.col("composite_bed_id"),
        F.col("b.bed_number").alias("bed_no"),
        F.col("b.bed_type_code").alias("bed_type"),
        F.col("b.has_ventilator").cast(BooleanType()),
        F.col("b.has_monitor").cast(BooleanType()),
        "is_active", "ward_sk", "hospital_id"
)
print(f"  DIM_BED      : {dim_bed.count():>8,} rows")


dim_bed.show()

# # Dim Diagnosis

dim_diagnosis = (
    silver_dfs["diagnosis"].alias("d")

    # 1. صياغة المفتاح المركب فوراً في البداية لضمان فرادة التشخيص عبر المستشفيات
    .withColumn("comp_diag_id",
                F.concat_ws("-", F.col("d.diagnosis_id"), F.col("d.hospital_id")))


    # 3. توليد الـ Surrogate Key
    .withColumn("diagnosis_sk",
                F.monotonically_increasing_id().cast(IntegerType()))

    # 4. الـ Select النهائية بمسميات نظيفة وثابتة
    .select(
        "diagnosis_sk",
        F.col("comp_diag_id"),
        'diagnosis_id',
        F.col("diagnosis_code").alias("dig_cd"),
        F.col("diagnosis_code").alias("icd10_code"),
        F.col("diagnosis_desc").cast(StringType()),
        F.col("diagnosis_type_code").alias("diagnosis_type_cd"),
    )
)

print(f"  DIM_DIAGNOSIS     : {dim_diagnosis.count():>8,} rows")

dim_diagnosis.limit(40).toPandas()

#

dim_diagnosis.printSchema()

# # Dim Treatment

dim_treatment = (
    silver_dfs["treatment"].alias("t")

    # 1. Composite key
    .withColumn("comp_treat_id",
                F.concat_ws("-", F.col("t.treatment_id"), F.col("t.hospital_id")))

    # 2. Deduplicate BEFORE join — row_number per treatment
    .withColumn("_rn",
                F.row_number().over(
                    Window.partitionBy("comp_treat_id")
                    .orderBy(F.col("t.treatment_ordered_at").desc_nulls_last())))
    .filter(F.col("_rn") == 1)  # ✅ FIXED: filter BEFORE join to avoid row multiplication
    .drop("_rn")

    # 3. Now join dim_diagnosis safely
    .join(
        dim_diagnosis.select("diagnosis_sk", "comp_diag_id"),
        F.concat_ws("-", F.col("t.diagnosis_id"), F.col("t.hospital_id")) == F.col("comp_diag_id"),
        "inner"
    )
    .withColumn("treatment_category",  F.lit(None).cast(StringType()))
    .withColumn("route_cd",            F.lit(None).cast(StringType()))
    .withColumn("frequency_cd",        F.lit(None).cast(StringType()))
    .withColumn("requires_specialist", F.lit(None).cast(BooleanType()))
    .withColumn("avg_duration_days",   F.lit(None).cast(DecimalType(5, 2)))
    .withColumn("treatment_sk",        F.monotonically_increasing_id().cast(IntegerType()))
    .select(
        "treatment_sk",
        F.col("comp_treat_id"),
        'treatment_id',
        'diagnosis_sk',
        F.col("treatment_code").alias("treatment_cd"),
        F.col("treatment_type_code").alias("ttype_cd"),
        F.col("treatment_desc").cast(StringType()),
        "hospital_id",
        "diagnosis_id"
    )
)

print(f"  DIM_TREATMENT     : {dim_treatment.count():>8,} rows")


dim_treatment.limit(10).toPandas()

dim_treatment.printSchema()

# # Dim Medicine

dim_medicine = (
    silver_dfs["medicine"].alias("m")

    # 1. صياغة المفتاح المركب للدواء (medicine_id + hospital_id) لضمان الفرادة
    .withColumn("comp_med_id",
                F.concat_ws("-", F.col("m.medicine_id"), F.col("m.hospital_id")))

    # 2. تجهيز الاسم للتنظيف
    .withColumn("_medicine_name_trimmed",
                F.trim(F.lower(F.col("m.medicine_name"))))

    # 3. إزالة التكرار بناءً على (اسم الدواء المُنظف + المستشفى) عشان الداتا متدخلش في بعضها
    .withColumn("_rn",
                F.row_number().over(
                    # <--- التعديل الجوهري هنا لحماية الداتا
                    Window.partitionBy(
                        "_medicine_name_trimmed", "m.hospital_id")
                    .orderBy(F.col("m.medicine_id").desc_nulls_last())))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_medicine_name_trimmed")

    # 4. توليد الـ Surrogate Key
    .withColumn("medicine_sk",
                F.monotonically_increasing_id().cast(IntegerType()))

    # 5. الـ Select النهائية بالمفتاح المركب الجديد
    .select(
        "medicine_sk",
        F.col("comp_med_id"),
        'medicine_id',
        # OLTP: eda_code → DWH: eda_cd
        F.col("eda_code").alias("eda_cd"),
        F.col("medicine_name").alias("med_name"),
        F.col("type_code").alias("type_cd"),
        # OLTP: form_code → DWH: form_cd (A6)
        F.col("form_code").alias("form_cd"),
        F.col("unit_cost").cast(DecimalType(10, 2)),
    )
)

print(f"  DIM_MEDICINE      : {dim_medicine.count():>8,} rows")

dim_medicine.limit(250).toPandas()

# dim_ambulance is defined below in the Dim Ambulance section


silver_dfs['appointment'].printSchema()

silver_dfs['visit'].printSchema()

dim_doctor.printSchema()

# # Fact_treatment_meds

from pyspark.sql import functions as F

Fact_treatment_meds = (
    silver_dfs["treatment_meds"].alias("tm")

    .withColumn(
        "comp_treatmentmed_hospital_id",
        F.concat_ws(
            "-",
            F.col("tm.treatment_med_id"),
            F.col("tm.hospital_id")
        )
    )

    .withColumn(
        "treatment_med_sk",
        F.monotonically_increasing_id()
    )

    # =========================
    # Join Treatment Dimension
    # =========================
    .join(
        dim_treatment.alias("dt"),
        F.concat_ws(
            "-",
            F.col("tm.treatment_id"),
            F.col("tm.hospital_id")
        ) == F.col("dt.comp_treat_id"),
        "inner"
    )

    # =========================
    # Join Medicine Dimension
    # =========================
    .join(
        dim_medicine.alias("dm"),
        F.concat_ws(
            "-",
            F.col("tm.medicine_id"),
            F.col("tm.hospital_id")
        ) == F.col("dm.comp_med_id"),
        "inner"
    )

    # =========================
    # Join Treatment Table
    # =========================
    .join(
        silver_dfs["treatment"]
        .select(
            "treatment_id",
            "hospital_id",
            "treatment_ordered_at"
        )
        .alias("tr"),
        (
            (F.col("tm.treatment_id") == F.col("tr.treatment_id")) &
            (F.col("tm.hospital_id") == F.col("tr.hospital_id"))
        ),
        "inner"
    )

    # =========================
    # Join Date Dimension
    # =========================
    .join(
        dim_date.select(
            F.col("date_sk").alias("treatment_date_sk"),
            F.col("full_date")
        ).alias("dd"),
        F.to_date(F.col("tr.treatment_ordered_at")) ==
        F.col("dd.full_date"),
        "inner"
    )

    # =========================
    # Final Columns
    # =========================
    .select(
        "treatment_med_sk",
        F.col("tm.treatment_med_id").alias("treatment_med_id"),
        F.col("tm.hospital_id").alias("hospital_id"),
        "comp_treatmentmed_hospital_id",

        F.col("dt.treatment_sk").alias("treatment_sk"),
        F.col("dm.medicine_sk").alias("medicine_sk"),

        F.col("treatment_date_sk"),

        F.col("tm.meds_total"),
        F.col("tm.meds_seq"),
        F.col("tm.quantity"),
        F.col("tm.dosage"),
        F.col("tm.dosage_unit")
    )
)

print(f"FACT_TREATMENT_MEDS : {Fact_treatment_meds.count():>8,} rows")

Fact_treatment_meds.show(50)

# # Dim Ambulance

dim_ambulance = silver_dfs["ambulance"].select(
    F.monotonically_increasing_id().cast("int").alias("ambulance_sk"),
    "ambulance_id",
    "plate_number",
    "ambulance_type_code",
    'hospital_id'
)

dim_ambulance.show(100)

# # Fact Visit

# create fact_visit
v = silver_dfs["visit"].alias("v")

# join visit with patient
v = v.join(
    dim_patient.select("patient_sk", F.col("comp_patient_id").alias("comp_patient_id_dim")),
    F.concat_ws("-", F.col("v.patient_id"), F.col("v.hospital_id")) == F.col("comp_patient_id_dim"),
    how="inner"
)

# join visit with hospital
v = v.join(
    dim_hospital.select("hospital_id", "hospital_sk"),
    on="hospital_id",
    how="inner"
)

# join visit with appointment to get doctor_id
v = v.join(
    silver_dfs["appointment"].select("appointment_ref_no", "doctor_id", "hospital_id"),
    on=["appointment_ref_no", "hospital_id"],
    how="inner"
)

# join with dim_doctor
v = v.join(
    dim_doctor.select("doctor_sk", F.col("comp_doctor_id").alias("comp_doctor_id_dim")),
    F.concat_ws("-", F.col("v.doctor_id"), F.col("v.hospital_id")) == F.col("comp_doctor_id_dim"),
    how="inner"
)

# join with visit_diagnosis to get diagnosis_id
v = v.join(
    silver_dfs["visit_diagnosis"].select("visit_ref_no", "diagnosis_id", "hospital_id"),
    on=["visit_ref_no", "hospital_id"],
    how="inner"
)

# join with dim_diagnosis
v = v.join(
    dim_diagnosis.select("diagnosis_sk", F.col("comp_diag_id")),
    F.concat_ws("-", F.col("diagnosis_id"), F.col("v.hospital_id")) == F.col("comp_diag_id"),
    how="inner"
)

v = v.withColumn("visit_sk", F.monotonically_increasing_id().cast("int"))

# join dim_treatment — use comp_treat_id to avoid hospital_id ambiguity
v = v.join(
    dim_treatment.select(
        "treatment_sk",
        F.col("comp_treat_id")
    ),
    F.concat_ws("-", F.col("diagnosis_id"), F.col("v.hospital_id")) == F.col("comp_treat_id"),
    how="inner"
)

# join dim_date for checkin
v = v.join(
    dim_date.select(
        F.col("date_sk").alias("checkin_at_sk"),
        F.col("full_date").alias("checkin_date")
    ),
    F.to_date(F.col("v.visit_checkin_at")) == F.col("checkin_date"),
    how="inner"
)

# join dim_date for checkout
v = v.join(
    dim_date.select(
        F.col("date_sk").alias("checkout_at_sk"),
        F.col("full_date").alias("checkout_date")
    ),
    F.to_date(F.col("v.visit_checkout_at")) == F.col("checkout_date"),
    how="inner"
)

v = v.withColumn(
    "is_admission",
    F.when(
        F.to_date(F.col("v.visit_checkin_at")) == F.to_date(F.col("v.visit_checkout_at")),
        F.lit(False)
    ).otherwise(F.lit(True))
)

fact_visit = v.select(
    "visit_sk", "visit_ref_no", "patient_sk", "hospital_sk",
    'doctor_sk', 'diagnosis_sk', 'treatment_sk',
    'checkin_at_sk', 'checkout_at_sk',
    'visit_type_code', 'visit_status_code', 'is_admission'
)

print(f"FACT_VISIT : {fact_visit.count():>8,} rows")


fact_visit.show()

# verification cells below


# select patsk = 868 from dim patient to verify the join keys, select
dim_patient.filter(F.col("patient_sk") == 341).select(
    "comp_patient_id").show(1, False)

dim_doctor.filter(F.col("doctor_sk") == 7).select(
    "comp_doctor_id").show(1, False)

dim_diagnosis.filter(F.col("diagnosis_sk") == 1).select(
    "comp_diag_id").show(1, False)

# # Fact Admissions

silver_dfs['admission'].printSchema()

dim_ward.printSchema()

dim_doctor.printSchema()

silver_dfs['visit'].printSchema()

dim_date.printSchema()

# (duplicate removed)


# (duplicate removed)


dim_ward.columns

adm = silver_dfs['admission'].alias("adm")

fact_admissions = (
    adm.select(
        "admission_id",
        "patient_id",
        "ward_id",
        "hospital_id",
        "bed_id",
        "visit_ref_no",
        "admitted_at",
        "discharged_at",  # Added
        "admission_type_code",
        "length_of_stay_days",
        "discharge_condition_code"
    )

    # =========================
    # Patient
    # =========================
    .join(
        dim_patient.select(
            "patient_sk",
            "comp_patient_id"
        ).alias("dp"),
        F.concat_ws(
            "-",
            F.col("adm.patient_id"),
            F.col("adm.hospital_id")
        ) == F.col("dp.comp_patient_id"),
        "inner"
    )

    # =========================
    # Ward
    # =========================
    .join(
        dim_ward.select(
            "ward_sk",
            "composite_ward_id"
        ).alias("dw"),
        F.concat_ws(
            "-",
            F.col("adm.ward_id"),
            F.col("adm.hospital_id")
        ) == F.col("dw.composite_ward_id"),
        "inner"
    )

    # =========================
    # Hospital
    # =========================
    .join(
        dim_hospital.select(
            "hospital_id",
            "hospital_sk"
        ).alias("dh"),
        F.col("adm.hospital_id") == F.col("dh.hospital_id"),
        "inner"
    )

    # =========================
    # Bed
    # =========================
    .join(
        dim_bed.select(
            "bed_sk",
            "composite_bed_id"
        ).alias("db"),
        F.concat_ws(
            "-",
            F.col("adm.bed_id"),
            F.col("adm.hospital_id")
        ) == F.col("db.composite_bed_id"),
        "inner"
    )

    # =========================
    # Visit -> Doctor
    # =========================
    .join(
        silver_dfs['visit']
        .select(
            "visit_ref_no",
            "hospital_id",
            "doctor_id"
        )
        .alias("v"),
        (
            (F.col("adm.visit_ref_no") == F.col("v.visit_ref_no")) &
            (F.col("adm.hospital_id") == F.col("v.hospital_id"))
        ),
        "inner"
    )

    # =========================
    # Doctor
    # =========================
    .join(
        dim_doctor.select(
            "doctor_sk",
            F.col("comp_doctor_id").alias("comp_doctor_id_dim")
        ).alias("dd"),
        F.concat_ws(
            "-",
            F.col("v.doctor_id"),
            F.col("adm.hospital_id")
        ) == F.col("dd.comp_doctor_id_dim"),
        "inner"
    )

    # =========================
    # Admission Date
    # =========================
    .join(
        dim_date.select(
            F.col("date_sk").alias("admitted_at_sk"),
            F.col("full_date").alias("admitted_full_date")
        ),
        F.to_date(F.col("adm.admitted_at")) ==
        F.col("admitted_full_date"),
        "inner"
    )

    # =========================
    # Discharge Date
    # =========================
    .join(
        dim_date.select(
            F.col("date_sk").alias("discharged_at_sk"),
            F.col("full_date").alias("discharged_full_date")
        ),
        F.to_date(F.col("adm.discharged_at")) ==
        F.col("discharged_full_date"),
        "inner"
    )

    # =========================
    # Time Dimension
    # =========================
    .join(
        dim_time.select(
            "time_sk",
            "full_time"
        ).alias("tm"),
        F.date_format(
            F.col("adm.admitted_at"),
            "HH:mm:ss"
        ) == F.col("tm.full_time"),
        "inner"
    )
)

# =========================
# Surrogate Key
# =========================
fact_admissions = fact_admissions.withColumn(
    "admission_sk",
    F.monotonically_increasing_id().cast(IntegerType())
)

# =========================
# Final Fact Table
# =========================
fact_admissions = fact_admissions.select(
    "admission_sk",
    "admission_id",
    "patient_sk",
    "doctor_sk",
    "hospital_sk",
    "ward_sk",
    "bed_sk",
    "admitted_at_sk",
    "discharged_at_sk",
    "admission_type_code",
    "length_of_stay_days",
    "discharge_condition_code"
)

print(f"FACT_ADMISSIONS : {fact_admissions.count():>8,} rows")

fact_admissions.show(5, truncate=False)

fact_admissions.printSchema()

fact_admissions.limit(10).toPandas()

# print pat id with patsk = 2
dim_patient.filter(F.col("patient_sk") == 2).select(
    "comp_patient_id").show(1, False)

# hospital id with hospSK = 3
dim_hospital.filter(F.col("hospital_sk") == 3).select(
    "hospital_id").show(1, False)

# ward id with wardSK = 4
dim_ward.filter(F.col("ward_sk") == 4).select("ward_id").show(1, False)

# bed id with bedSK = 0
dim_bed.filter(F.col("bed_sk") == 0).select("bed_id").show(1, False)

# doctor id with docSK = 15
dim_doctor.filter(F.col("doctor_sk") == 15).select(
    "comp_doctor_id").show(1, False)

# # Fact Emergency

silver_dfs['dispatch_request'].printSchema()

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

fact_emergency = (
    silver_dfs['dispatch_request']

    # 1. Join dim_ambulance — drop hospital_id to avoid ambiguity with dim_hospital join
    .join(
        dim_ambulance.select("ambulance_sk", "ambulance_id", "hospital_id"),
        on=["ambulance_id", "hospital_id"],
        how="inner"
    )

    # 2. Join dim_hospital
    .join(
        dim_hospital.select(F.col("hospital_id").alias("hosp_id_dim"), "hospital_sk"),
        F.col("hospital_id") == F.col("hosp_id_dim"),  # ✅ FIXED: alias avoids ambiguity
        how="inner"
    )
    .drop("hosp_id_dim")

    # 3. Join dim_patient
    .join(
        dim_patient.select("patient_sk", "comp_patient_id"),
        F.concat_ws("-", F.col("patient_id"), F.col("hospital_id")) == F.col("comp_patient_id"),
        how="inner"
    )

    # 4. Date keys
    .withColumn("call_date_sk",             F.date_format(F.col("call_at"),             "yyyyMMdd").cast(IntegerType()))
    .withColumn("scene_arrive_date_sk",      F.date_format(F.col("arrived_scene_at"),    "yyyyMMdd").cast(IntegerType()))
    .withColumn("hospital_arrive_date_sk",   F.date_format(F.col("arrived_hospital_at"), "yyyyMMdd").cast(IntegerType()))

    # 4b. Time formatted strings
    .withColumn("call_time_formatted",             F.date_format(F.col("call_at"),             "HH:mm:ss"))
    .withColumn("scene_arrive_time_formatted",      F.date_format(F.col("arrived_scene_at"),    "HH:mm:ss"))
    .withColumn("hospital_arrive_time_formatted",   F.date_format(F.col("arrived_hospital_at"), "HH:mm:ss"))

    # 5. Time metrics in minutes
    .withColumn("response_time_min",  (F.col("arrived_scene_at").cast("long")    - F.col("call_at").cast("long")) / 60)
    .withColumn("transport_time_min", (F.col("arrived_hospital_at").cast("long") - F.col("arrived_scene_at").cast("long")) / 60)
    .withColumn("total_time_min",     (F.col("arrived_hospital_at").cast("long") - F.col("call_at").cast("long")) / 60)

    # 6. Join dim_time for call
    .join(
        dim_time.select("time_sk", F.col("full_time").alias("call_full_time")),
        F.col("call_time_formatted") == F.col("call_full_time"),
        how="left"
    )
    .withColumnRenamed("time_sk", "call_time_sk")

    # 6b. Join dim_time for scene arrive
    .join(
        dim_time.select("time_sk", F.col("full_time").alias("scene_full_time")),
        F.col("scene_arrive_time_formatted") == F.col("scene_full_time"),
        how="left"
    )
    .withColumnRenamed("time_sk", "scene_arrive_time_sk")

    # 6c. Join dim_time for hospital arrive
    .join(
        dim_time.select("time_sk", F.col("full_time").alias("hospital_full_time")),
        F.col("hospital_arrive_time_formatted") == F.col("hospital_full_time"),
        how="left"
    )
    .withColumnRenamed("time_sk", "hospital_arrive_time_sk")

    # 7. Surrogate key
    .withColumn("emergency_sk", F.monotonically_increasing_id().cast("bigint"))

    # 8. Final select
    .select(
        "emergency_sk",
        F.col("dispatch_id"),
        "patient_sk",
        "ambulance_sk",
        "hospital_sk",
        "call_date_sk",
        "call_time_sk",
        "scene_arrive_date_sk",
        "scene_arrive_time_sk",
        "hospital_arrive_date_sk",
        "hospital_arrive_time_sk",
        F.col("response_time_min").cast("decimal(8,2)"),
        F.col("transport_time_min").cast("decimal(8,2)"),
        F.col("total_time_min").cast("decimal(8,2)"),
        F.col("triage_level").cast("tinyint"),
        F.col("emergency_type_code").alias("emergency_type").cast("string"),
        F.col("dispatch_status_code").alias("dispatch_status_cd").cast("string")
    )
)

print(f"  FACT_EMERGENCY     : {fact_emergency.count():>8,} rows")


fact_emergency.printSchema()

fact_emergency = fact_emergency.select(
    'emergency_sk',
    'dispatch_id',
    'ambulance_sk',
    'hospital_sk',
    'patient_sk',
    'call_date_sk',
    'call_time_sk',
    'scene_arrive_date_sk',
    'scene_arrive_time_sk',
    'hospital_arrive_date_sk',
    'hospital_arrive_time_sk',
    'response_time_min',
    'transport_time_min',
    'total_time_min',
    'triage_level',
    'emergency_type',
    'dispatch_status_cd'
)

fact_emergency.limit(10).toPandas()

# print ambulance with sk = 2
dim_ambulance.filter(F.col("ambulance_sk") == 2).select(
    "ambulance_id").show(1, False)

# print hospital with sk = 3
dim_hospital.filter(F.col("hospital_sk") == 3).select(
    "hospital_id").show(1, False)

# print patient with sk = 413
dim_patient.filter(F.col("patient_sk") == 413).select(
    "comp_patient_id").show(1, False)

# print currun working directory
import os
print("Current working directory:", os.getcwd())

# (duplicate removed)


# (duplicate removed)


# ─── Write ALL Dims and Facts to Snowflake ───
dataframes_to_export = {
    # Dimensions
    "DIM_DATE":            dim_date,
    "DIM_TIME":            dim_time,
    "DIM_PATIENT":         dim_patient,
    "DIM_HOSPITAL":        dim_hospital,
    "DIM_DEPARTMENT":      dim_department,
    "DIM_DOCTOR":          dim_doctor,
    "DIM_WARD":            dim_ward,
    "DIM_BED":             dim_bed,
    "DIM_DIAGNOSIS":       dim_diagnosis,
    "DIM_TREATMENT":       dim_treatment,
    "DIM_MEDICINE":        dim_medicine,
    "DIM_AMBULANCE":       dim_ambulance,
    # Facts
    "FACT_ADMISSIONS":     fact_admissions,
    "FACT_VISIT":          fact_visit,
    "FACT_TREATMENT_MEDS": Fact_treatment_meds,
    "FACT_EMERGENCY":      fact_emergency,   # ✅ FIXED: was missing
}

# ─── Write each DataFrame as its own Snowflake table ───
for table_name, df in dataframes_to_export.items():
    print(f"⏳ Writing {table_name} to Snowflake...")

    df.write \
      .format("net.snowflake.spark.snowflake") \
      .options(**SF_OPTIONS) \
      .option("dbtable", table_name) \
      .mode("overwrite") \
      .save()

    print(f"✅ {table_name} written successfully.")

print("\n🎉 All tables loaded into Snowflake GOLD schema.")


print(f"  FACT_ADM     : {fact_admissions.count():>8,} rows")


spark.stop()
