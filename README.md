# 🏥 EHP – Enterprise Hospital Data Platform

A hybrid **batch + streaming** data engineering platform that ingests data from multiple hospital branches, processes it through a medallion architecture (Bronze → Silver → Gold), and serves both an analytical data warehouse (Snowflake) and a real-time patient/bed monitoring dashboard.

---

## 🏗️ Architecture

![Architecture](Architecture.jpeg)

The platform is built around two parallel pipelines sharing the same infrastructure stack (Docker Compose: Airflow, Spark, Hadoop/Hive, Kafka, Debezium, Snowflake, Grafana).

### 1. Batch Pipeline (Bronze → Silver → Gold)
Orchestrated by **Apache Airflow**, running three **Spark** jobs in sequence:

| Stage | Script | Description |
|---|---|---|
| Bronze | `batch-pipeline/postgres_to_s3_bronze.py` | Extracts every table from each hospital's Postgres database (`hospital_1`, `hospital_2`, `hospital_3`) and lands it as raw Parquet in S3. |
| Silver | `batch-pipeline/s3_bronze_to_s3_silver.py` | Reads each table across all hospital bronze folders, unions them, tags rows with `hospital_id` / `ingestion_time`, and writes a consolidated Silver dataset. |
| Gold | `batch-pipeline/s3_silver_to_snowflake_gold.py` | Builds the star-schema dimensional model and loads it into the `EHP_DWH.GOLD` schema in Snowflake. |

Airflow DAG: `batch-pipeline/hospital_etl_pipeline_dag.py` (`hospital_etl_pipeline`, daily schedule, `bronze → silver → gold`, one `SparkSubmitOperator` per stage).

### 2. Streaming Pipeline (Kafka → Spark → Postgres/Snowflake)

| Component | Script | Description |
|---|---|---|
| Producer | `streaming-pipeline/csv_to_kafka_producer.py` | Simulates live bed-status events (`bed_status_topic`) from `BDST_shuffled.csv` across hospitals (Cairo, Giza, Alex, Aswan). |
| Consumer | `streaming-pipeline/Streaming_Kafka_To_Postgres.py` | Spark Structured Streaming job that consumes Kafka bed-status events, enriches them with ward/department lookups, and writes aggregates to Snowflake (`BED_STATUS` schema). |
| Vitals Feed | `streaming-pipeline/Dashboard Streamlit/push_vitals.py` | Replays patient vitals (`VITL_new.csv`) as a live JSON feed for the dashboard. |
| Dashboard | `streaming-pipeline/Dashboard Streamlit/dashboard_stramlit.py` | Real-time **Streamlit** dashboard showing patient vitals and bed status. |

## ⭐ Data Warehouse Model (Gold Layer – Snowflake)

![Hospital OLAP ERD](batch-pipeline/Pipeline%20execution%20screenshots/hospital_olap_erd.png)

**Dimensions:** `Dim_Date`, `Dim_Time`, `Dim_Patient`, `Dim_Hospital`, `Dim_Department`, `Dim_Doctor`, `Dim_Ward`, `Dim_Bed`, `Dim_Diagnosis`, `Dim_Treatment`, `Dim_Medicine`, `Dim_Ambulance`
**Facts:** `Fact_Admissions`, `Fact_Visit`, `Fact_Treatment_Meds`, `Fact_Emergency`

ERD source file: `batch-pipeline/Final_OLAP.erd.json` (editable in [erd-editor](https://github.com/dineug/erd-editor)).

## 🧰 Infrastructure (`docker-compose.yml`)

A single merged Docker Compose stack (adapted from Airflow's official example) running:
- **Airflow** (webserver, scheduler, worker, triggerer) with CeleryExecutor
- **Hadoop / Hive / Spark** cluster (master, worker1, history server, Jupyter)
- **Kafka** (`kafka1`) + **Debezium** (`connect`) for CDC + **Conduktor Console** for Kafka management
- Shared **Postgres** instance hosting 4 databases (`airflow`, `mydb`, `metastore`, `hospital_db`)
- **Redis** (Celery broker)
- **Grafana** for monitoring/visualization

See the comments at the top of `docker-compose.yml` for the full port mapping and what was merged/changed from the original template files.

## 📁 Repository Structure

```
├── Architecture.jpeg                     # High-level system architecture
├── docker-compose.yml                    # Full infra stack (Airflow/Spark/Kafka/Postgres/Grafana)
├── .env                                  # Environment variables (Airflow, Snowflake, SMTP)
├── batch-pipeline/
│   ├── hospital_etl_pipeline_dag.py      # Airflow DAG orchestrating bronze→silver→gold
│   ├── postgres_to_s3_bronze.py          # Bronze layer job
│   ├── s3_bronze_to_s3_silver.py         # Silver layer job
│   ├── s3_silver_to_snowflake_gold.py    # Gold layer job (dims + facts → Snowflake)
│   ├── Final_OLAP.erd.json               # Star-schema ERD source
│   └── Pipeline execution screenshots/   # Execution evidence (S3 buckets, pipeline graph, etc.)
└── streaming-pipeline/
    ├── csv_to_kafka_producer.py          # Bed-status event producer
    ├── Streaming_Kafka_To_Postgres.py    # Spark streaming consumer/aggregator
    ├── WARD.csv / DPMT.csv               # Ward/department lookup data
    └── Dashboard Streamlit/
        ├── dashboard_stramlit.py         # Live Streamlit dashboard
        ├── push_vitals.py                # Vitals data feeder
        └── VITL_new.csv                  # Sample vitals dataset
```

## ▶️ Running the Project

1. Copy `.env` and fill in your own Airflow/Snowflake/SMTP secrets (see ⚠️ note below).
2. `docker compose up -d` to start the full stack (Airflow UI on `:8080`, Spark master UI on `:8084`, Conduktor on `:8085`, Jupyter on `:8888`, Grafana on `:3000`).
3. Copy the `batch-pipeline` scripts into the Airflow `dags/scripts/` folder and unpause the `hospital_etl_pipeline` DAG.
4. Run `streaming-pipeline/csv_to_kafka_producer.py` to start emitting bed-status events, then submit `Streaming_Kafka_To_Postgres.py` to the Spark cluster to consume them.
5. Run `streamlit run "streaming-pipeline/Dashboard Streamlit/dashboard_stramlit.py"` alongside `push_vitals.py` for the live vitals dashboard.

## 📦 Dataset

The batch pipeline's source data (hospital Postgres tables: admissions, visits, patients, doctors, wards, beds, diagnoses, treatments, medicines, ambulance, emergency, etc.) is too large to host in this repository.

🔗 **[Batch data – Google Drive](https://drive.google.com/drive/folders/1XJzfWoCvtOJZq9nr4cyxP1YCGr8Zvv3C)**

To run the batch pipeline locally, download the data from the link above and load it into the `hospital_1`, `hospital_2`, `hospital_3` Postgres databases (matching the table names expected by `batch-pipeline/postgres_to_s3_bronze.py`) before triggering the `hospital_etl_pipeline` DAG.

The streaming pipeline's sample CSVs (`BDST_shuffled.csv`, `WARD.csv`, `DPMT.csv`, `VITL_new.csv`) are small and already included under `streaming-pipeline/`.
