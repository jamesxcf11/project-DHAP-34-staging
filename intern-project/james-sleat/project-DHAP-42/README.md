# DHAP-42 — Local CSV → MinIO Parquet Ingestion Pipeline

**Author:** James Sleat
**Date:** March 2026

## Overview

An Airflow-based pipeline that:
1. Reads a local CSV (`dags/extraction/sample.csv`)
2. Validates columns/types against a YAML schema contract
3. Transforms data (strip whitespace, null handling, type casting)
4. Converts to Parquet format
5. Uploads to MinIO object storage

## Prerequisites

- Docker & Docker Compose installed
- Ports available: **8080** (Airflow UI), **9000** (MinIO API), **9001** (MinIO Console), **5433** (Postgres), **6379** (Redis)

## Quick Start

```bash
# 1. Copy the environment file
cp .env.sample .env

# 2. Build and start all services
docker compose up --build -d

# 3. Wait ~30s for Airflow to initialize, then open:
#    Airflow UI:    http://localhost:8080  (user: airflow / pass: airflow)
#    MinIO Console: http://localhost:9001  (user: minioadmin / pass: minioadmin)

# 4. In the Airflow UI, find DAG "email_thread_summaries_to_minio" and trigger it.

# 5. After the DAG succeeds, browse MinIO Console → bucket "data-lake" →
#    folder "email_thread_summaries/" to see the uploaded Parquet file.

# 6. Tear down
docker compose down -v
```

## Project Structure

```
project-DHAP-42/
├── docker-compose.yml          # Airflow + MinIO + supporting services
├── Dockerfile                  # Custom Airflow image with Python deps
├── requirements.txt            # Python dependencies (pandas, pyarrow, minio, pyyaml)
├── .env.sample                 # Environment variables template
├── .gitignore
├── README.md
├── dags/
│   ├── extraction/
│   │   └── sample.csv          # Source dataset (email_thread_summaries)
│   └── ingestion/
│       └── email_thread_summaries_to_minio.py   # The DAG
└── ingestion/
    └── email_thread_summaries/
        ├── MANIFEST.md          # Dataset manifest
        ├── .env.sample          # MinIO-specific env template
        └── config/
            └── schema_expected.yaml  # Schema contract
```

## DAG Tasks

| # | Task ID | Description |
|---|---------|-------------|
| 1 | `file_check` | Verify CSV and schema files exist |
| 2 | `schema_validation` | Validate CSV columns/types against `schema_expected.yaml` |
| 3 | `transform` | Strip whitespace, handle nulls, cast types |
| 4 | `parquet_conversion` | Convert transformed data to Parquet (pyarrow) |
| 5 | `upload_to_minio` | Upload Parquet to MinIO bucket `data-lake` |

## Services

| Service | Port | Purpose |
|---------|------|---------|
| Airflow Webserver | 8080 | DAG UI |
| Airflow Scheduler | — | Schedules DAGs |
| Airflow Worker | — | Executes tasks (Celery) |
| Postgres | 5433 | Airflow metadata database |
| Redis | 6379 | Celery message broker |
| MinIO | 9000 / 9001 | Object storage (API / Console) |

## What is MinIO?

MinIO is an S3-compatible object storage server. Think of it as a local version of AWS S3. You can store files (objects) in buckets and access them via standard S3 APIs. In this project, we use it to store the Parquet output of our data pipeline. You can browse files in the MinIO Console at `http://localhost:9001`.
