"""Generic helpers shared by every layer: logging, lake access, time, watermarks, file formats."""
import io
import json
import logging
import sys
import traceback
from datetime import datetime, timezone

import pandas as pd
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.filedatalake import DataLakeServiceClient

from config import META_CONTAINER, STORAGE_ACCOUNT, STORAGE_KEY


# ---------- logging ----------

def get_logger(name):
    """Return a logger that prints time, level and message, and silence the Azure SDK's
    request-by-request INFO logging so the Airflow task log stays readable."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger("azure").setLevel(logging.WARNING)
    return logging.getLogger(name)


# ---------- time ----------

def utc_now():
    """Current time as a timezone-aware UTC datetime, so every comparison uses the same clock."""
    return datetime.now(timezone.utc)


# ---------- lake connection ----------

_service = None


def get_lake():
    """Connect to the ADLS Gen2 account once with the account key and reuse the connection."""
    global _service
    if _service is None:
        if not STORAGE_ACCOUNT or not STORAGE_KEY:
            raise RuntimeError(
                "Storage account name or key is missing. Set AZURE_STORAGE_ACCOUNT_NAME and "
                "AZURE_STORAGE_ACCOUNT_KEY in .env (laptop) or as Airflow Variables (VM)."
            )
        _service = DataLakeServiceClient(
            account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
            credential=STORAGE_KEY,
        )
    return _service


def write_bytes(container, path, data):
    """Write a whole file to the lake, replacing it if it exists. Parent folders are created."""
    file_client = get_lake().get_file_system_client(container).get_file_client(path)
    file_client.upload_data(data, overwrite=True)


def read_bytes(container, path):
    """Read a whole file from the lake. Returns None when the file does not exist."""
    file_client = get_lake().get_file_system_client(container).get_file_client(path)
    try:
        return file_client.download_file().readall()
    except ResourceNotFoundError:
        return None


def list_paths(container, folder, recursive=False):
    """List what is inside a lake folder as (name, is_directory) pairs.
    Returns an empty list when the folder does not exist yet."""
    fs = get_lake().get_file_system_client(container)
    try:
        return [(p.name, bool(p.is_directory)) for p in fs.get_paths(path=folder, recursive=recursive)]
    except ResourceNotFoundError:
        return []


# ---------- watermarks ----------

def read_watermark(name):
    """Read a watermark file from the meta container and return its datetime,
    or None if this layer has never finished a run."""
    raw = read_bytes(META_CONTAINER, name)
    if raw is None:
        return None
    return datetime.fromisoformat(json.loads(raw)["watermark"])


def write_watermark(name, value):
    """Save a new watermark. Called only after the data write succeeded,
    so a failed run leaves the old watermark in place and the next run retries the window."""
    body = {"watermark": value.isoformat(), "updated_at": utc_now().isoformat(timespec="seconds")}
    write_bytes(META_CONTAINER, name, json.dumps(body).encode("utf-8"))


# ---------- file formats ----------

def write_jsonl(container, path, records):
    """Write a list of dicts as JSON Lines: one record per line."""
    text = "".join(json.dumps(r) + "\n" for r in records)
    write_bytes(container, path, text.encode("utf-8"))


def read_jsonl(container, path):
    """Read a JSON Lines file back into a list of dicts."""
    raw = read_bytes(container, path)
    if raw is None:
        return []
    return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]


def write_parquet(container, path, df):
    """Write a DataFrame as a single Parquet file."""
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    write_bytes(container, path, buf.getvalue())


def read_parquet(container, path):
    """Read one Parquet file into a DataFrame, or None if it does not exist.
    Reading file by file avoids pandas trying to merge the partition column from the folder name."""
    raw = read_bytes(container, path)
    if raw is None:
        return None
    return pd.read_parquet(io.BytesIO(raw))


def write_csv(container, path, df):
    """Write a DataFrame as one flat CSV (for the dashboard tool)."""
    write_bytes(container, path, df.to_csv(index=False).encode("utf-8"))


# ---------- entry-point wrapper ----------

def run(main, log):
    """Run a layer's main(). On success print PIPELINE_OK; on any error log the full
    traceback and exit non-zero so Airflow marks the task failed and retries it."""
    try:
        main()
        print("PIPELINE_OK")
    except Exception:
        log.error("Pipeline failed:\n%s", traceback.format_exc())
        sys.exit(1)
