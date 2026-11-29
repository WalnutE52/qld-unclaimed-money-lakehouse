# Databricks notebook source
import requests
import os
import csv
import json
import shutil
import hashlib
import tempfile

from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Government API configuration
API_BASE = "https://www.data.qld.gov.au/api/action"

RESOURCE_ID = "872065ae-ddfd-4b5f-ad15-e1935dadd883"

# Databricks storage configuration
BASE_PATH = "/Volumes/qld_unclaimed_money/raw/source_files"

RAW_PATH = f"{BASE_PATH}/unclaimed_money"
LOG_PATH = f"{BASE_PATH}/logs"

# Snapshot configuration
SNAPSHOT_DATE = datetime.now(
    ZoneInfo("Australia/Brisbane")
).strftime("%Y-%m-%d")

FILE_NAME = f"unclaimed_money_{SNAPSHOT_DATE}.csv"

FILE_PATH = f"{RAW_PATH}/{FILE_NAME}"

MANIFEST_PATH = (
    f"{LOG_PATH}/unclaimed_money_{SNAPSHOT_DATE}.json"
)

print("Snapshot Date:", SNAPSHOT_DATE)
print("Destination:", FILE_PATH)

# COMMAND ----------

retry_strategy = Retry(
    total=3,
    backoff_factor=2,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"]
)

session = requests.Session()

adapter = HTTPAdapter(
    max_retries=retry_strategy
)

session.mount("https://", adapter)


def get_resource_metadata():

    response = session.get(
        f"{API_BASE}/resource_show",
        params={"id": RESOURCE_ID},
        timeout=60
    )

    response.raise_for_status()

    data = response.json()

    if not data.get("success"):
        raise RuntimeError(data.get("error"))

    return data["result"]

# COMMAND ----------

metadata = get_resource_metadata()

# The direct file URL (metadata["url"]) is blocked by the site's WAF
# bot challenge (HTTP 202, empty body). Use the CKAN datastore dump
# endpoint instead, which streams the full CSV.
DOWNLOAD_URL = (
    f"https://www.data.qld.gov.au/"
    f"datastore/dump/{RESOURCE_ID}"
)

SOURCE_LAST_MODIFIED = metadata.get("last_modified")

print("Dataset:", metadata.get("name"))
print("Format:", metadata.get("format"))
print("Source Last Modified:", SOURCE_LAST_MODIFIED)
print("Download URL:", DOWNLOAD_URL)

# COMMAND ----------

def ingest_snapshot():

    os.makedirs(RAW_PATH, exist_ok=True)
    os.makedirs(LOG_PATH, exist_ok=True)

    # Prevent duplicate ingestion on the same date
    if os.path.exists(FILE_PATH):

        if not os.path.exists(MANIFEST_PATH):
            raise RuntimeError(
                "Snapshot exists without a completion log. "
                "Please verify the existing file."
            )

        print("SKIPPED: Snapshot already exists.")
        print(FILE_PATH)

        return FILE_PATH

    total_bytes = 0
    checksum = hashlib.sha256()

    print("Starting full snapshot ingestion...")

    with tempfile.TemporaryDirectory() as temp_dir:

        temp_path = os.path.join(temp_dir, FILE_NAME)

        # Stream the complete CSV file
        with session.get(
            DOWNLOAD_URL,
            stream=True,
            timeout=(30, 120),
            headers={"Accept-Encoding": "identity"}
        ) as response:

            response.raise_for_status()

            content_length = response.headers.get(
                "Content-Length"
            )

            with open(temp_path, "wb") as file:

                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):

                    if chunk:
                        file.write(chunk)
                        checksum.update(chunk)
                        total_bytes += len(chunk)

            if content_length and not response.headers.get(
                "Content-Encoding"
            ):
                if total_bytes != int(content_length):
                    raise RuntimeError(
                        "Incomplete file download."
                    )

        # Validate CSV structure
        with open(
            temp_path,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.reader(file)
            header = next(reader)

        expected_columns = {
            "ClientId_ActNo",
            "Owner",
            "Amount",
            "SenderName",
            "DateRec",
            "PCode"
        }

        actual_columns = {
            col.strip().lower() for col in header
        }

        if not {
            col.lower() for col in expected_columns
        }.issubset(actual_columns):

            raise RuntimeError(
                f"Unexpected CSV header: {header}"
            )

        # Publish the validated snapshot
        try:

            shutil.copyfile(temp_path, FILE_PATH)

            if os.path.getsize(FILE_PATH) != total_bytes:
                raise RuntimeError(
                    "Snapshot file size verification failed."
                )

            # Save ingestion metadata
            ingestion_log = {
                "snapshot_date": SNAPSHOT_DATE,
                "file_name": FILE_NAME,
                "file_path": FILE_PATH,
                "resource_id": RESOURCE_ID,
                "source_url": DOWNLOAD_URL,
                "source_last_modified": SOURCE_LAST_MODIFIED,
                "file_size_bytes": total_bytes,
                "sha256": checksum.hexdigest(),
                "ingested_at": datetime.now(
                    timezone.utc
                ).isoformat(),
                "status": "SUCCESS"
            }

            with open(
                MANIFEST_PATH,
                "w",
                encoding="utf-8"
            ) as file:

                json.dump(
                    ingestion_log,
                    file,
                    indent=4
                )

        except Exception:

            for path in [FILE_PATH, MANIFEST_PATH]:
                if os.path.exists(path):
                    os.remove(path)

            raise

    print("SUCCESS: Snapshot ingested.")
    print("File:", FILE_PATH)
    print(
        "Size:",
        round(total_bytes / 1024 / 1024, 2),
        "MiB"
    )

    return FILE_PATH

# COMMAND ----------

snapshot_file = ingest_snapshot()

# COMMAND ----------

# DBTITLE 1,Publish ingestion task values
# Publish validated ingestion metadata as task values for downstream tasks
# (e.g. the bronze_to_silver task of the QLD_Unclaimed_Money_ETL job).
# Values are taken from the SUCCESS manifest - never guessed - so incomplete
# data can never be advertised to downstream tasks.
if not os.path.exists(MANIFEST_PATH):
    raise RuntimeError("Ingestion manifest missing - snapshot not validated")

with open(MANIFEST_PATH, encoding="utf-8") as file:
    ingestion_log = json.load(file)

if ingestion_log.get("status") != "SUCCESS":
    raise RuntimeError(f"Manifest status is {ingestion_log.get('status')} - not publishing task values")

# dbutils.jobs.taskValues.set() is the supported API; it is a no-op when the
# notebook runs outside a job, never an error
dbutils.jobs.taskValues.set(key="snapshot_date", value=ingestion_log["snapshot_date"])
dbutils.jobs.taskValues.set(key="snapshot_file", value=ingestion_log["file_name"])
dbutils.jobs.taskValues.set(key="manifest_path", value=MANIFEST_PATH)
dbutils.jobs.taskValues.set(key="processing_status", value=ingestion_log["status"])
print("Task values published: snapshot_date =", ingestion_log["snapshot_date"])