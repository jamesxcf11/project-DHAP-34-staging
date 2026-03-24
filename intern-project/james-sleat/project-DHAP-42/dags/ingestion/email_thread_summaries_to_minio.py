from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import yaml
import os
import tempfile
from minio import Minio

# Paths inside the Docker container
CSV_PATH = "/opt/airflow/dags/extraction/sample.csv"
SCHEMA_PATH = "/opt/airflow/ingestion/email_thread_summaries/config/schema_expected.yaml"
MANIFEST_PATH = "/opt/airflow/ingestion/email_thread_summaries/MANIFEST.md"
PARQUET_TMP_DIR = "/tmp/parquet_output"

# MinIO config from environment variables
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "data-lake")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"
MINIO_OBJECT_PREFIX = "email_thread_summaries/"

# Type mapping from schema YAML types to pandas dtypes
YAML_TO_PANDAS_DTYPE = {
    "integer": "int64",
    "text": "object",
    "float": "float64",
    "boolean": "bool",
}


def file_check():
    """Verify that CSV and schema files exist."""
    for path, label in [(CSV_PATH, "CSV"), (SCHEMA_PATH, "Schema")]:
        if not os.path.exists(path):
            raise FileNotFoundError(f"{label} file not found at {path}")
    print(f"All required files found.")


def validate_schema():
    """Compare CSV columns and types against schema_expected.yaml. Fail on mismatch."""
    with open(SCHEMA_PATH, "r") as f:
        expected = yaml.safe_load(f)

    df = pd.read_csv(CSV_PATH)

    expected_cols = [col["name"] for col in expected["columns"]]
    actual_cols = list(df.columns)
    if actual_cols != expected_cols:
        raise ValueError(
            f"Column mismatch! Expected {expected_cols}, got {actual_cols}"
        )

    for col_def in expected["columns"]:
        col_name = col_def["name"]
        expected_dtype = YAML_TO_PANDAS_DTYPE.get(col_def["type"])
        if expected_dtype is None:
            continue
        actual_dtype = str(df[col_name].dtype)
        # Allow object dtype for integer columns that contain NaN
        if expected_dtype == "int64" and actual_dtype == "float64":
            if not col_def.get("nullable", True):
                if df[col_name].isna().any():
                    raise ValueError(
                        f"Column '{col_name}' is not nullable but contains NaN values"
                    )
        elif actual_dtype != expected_dtype and expected_dtype != "object":
            raise ValueError(
                f"Type mismatch for column '{col_name}': expected {expected_dtype}, got {actual_dtype}"
            )

    print(f"Schema validation passed for {len(df)} rows, {len(expected_cols)} columns.")


def transform():
    """Normalize data: strip whitespace on strings, handle nulls, cast types."""
    with open(SCHEMA_PATH, "r") as f:
        expected = yaml.safe_load(f)

    df = pd.read_csv(CSV_PATH)

    # Strip whitespace on string/object columns
    for col in df.select_dtypes(include=["object"]).columns:
        df[col] = df[col].str.strip()

    # Type casting based on schema
    for col_def in expected["columns"]:
        col_name = col_def["name"]
        if col_def["type"] == "integer":
            if col_def.get("nullable", True):
                df[col_name] = pd.to_numeric(df[col_name], errors="coerce").astype(
                    "Int64"
                )
            else:
                df[col_name] = pd.to_numeric(df[col_name], errors="coerce")
                if df[col_name].isna().any():
                    raise ValueError(
                        f"Column '{col_name}' is not nullable but has null values after casting"
                    )
                df[col_name] = df[col_name].astype("int64")

    # Save transformed DataFrame as interim CSV for the next task
    interim_path = "/tmp/transformed_data.csv"
    df.to_csv(interim_path, index=False)
    print(f"Transform complete: {len(df)} rows written to {interim_path}")


def convert_to_parquet():
    """Read transformed CSV and write as Parquet file(s)."""
    interim_path = "/tmp/transformed_data.csv"
    df = pd.read_csv(interim_path)

    os.makedirs(PARQUET_TMP_DIR, exist_ok=True)
    parquet_file = os.path.join(PARQUET_TMP_DIR, "email_thread_summaries.parquet")
    df.to_parquet(parquet_file, engine="pyarrow", index=False)

    print(f"Parquet conversion complete: {parquet_file} ({os.path.getsize(parquet_file)} bytes)")


def upload_to_minio():
    """Upload Parquet file(s) from temp directory to MinIO bucket."""
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )

    # Ensure bucket exists
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)
        print(f"Created bucket: {MINIO_BUCKET}")

    # Upload all parquet files from temp directory
    uploaded = 0
    for root, dirs, files in os.walk(PARQUET_TMP_DIR):
        for file_name in files:
            if file_name.endswith(".parquet"):
                local_path = os.path.join(root, file_name)
                # Build object name relative to PARQUET_TMP_DIR
                rel_path = os.path.relpath(local_path, PARQUET_TMP_DIR)
                object_name = MINIO_OBJECT_PREFIX + rel_path.replace("\\", "/")

                client.fput_object(
                    MINIO_BUCKET,
                    object_name,
                    local_path,
                    content_type="application/octet-stream",
                )
                print(f"Uploaded: {object_name} -> s3://{MINIO_BUCKET}/{object_name}")
                uploaded += 1

    if uploaded == 0:
        raise RuntimeError(f"No Parquet files found in {PARQUET_TMP_DIR} to upload")

    print(f"Upload complete: {uploaded} file(s) uploaded to MinIO.")


with DAG(
    dag_id="email_thread_summaries_to_minio",
    start_date=datetime(2026, 3, 24),
    schedule_interval=None,
    catchup=False,
    description="Ingest CSV, validate schema, transform, convert to Parquet, and upload to MinIO",
) as dag:

    t_file_check = PythonOperator(
        task_id="file_check",
        python_callable=file_check,
    )

    t_validate = PythonOperator(
        task_id="schema_validation",
        python_callable=validate_schema,
    )

    t_transform = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    t_parquet = PythonOperator(
        task_id="parquet_conversion",
        python_callable=convert_to_parquet,
    )

    t_upload = PythonOperator(
        task_id="upload_to_minio",
        python_callable=upload_to_minio,
    )

    t_file_check >> t_validate >> t_transform >> t_parquet >> t_upload
