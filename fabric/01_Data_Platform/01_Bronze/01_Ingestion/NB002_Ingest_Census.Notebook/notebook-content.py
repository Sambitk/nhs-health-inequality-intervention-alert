# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "warehouse": {
# META       "default_warehouse": "d20a0d5c-517f-4c8c-97a5-e0921f1572d3",
# META       "known_warehouses": [
# META         {
# META           "id": "d20a0d5c-517f-4c8c-97a5-e0921f1572d3",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB002 | Bronze Ingestion: ONS Census 2021
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Source:** Office for National Statistics (ONS)  
# **Dataset:** Census 2021  
# **Notebook:** `NB002_Ingest_Census`
# 
# ## Purpose
# 
# This notebook ingests selected Census 2021 datasets into Microsoft Fabric.
# 
# Census data provides demographic and socioeconomic information required to understand population characteristics and differences between geographical areas.
# 
# It supports analysis of how population composition, housing, employment, ethnicity, disability and other characteristics relate to health outcomes.
# 
# ## Source Data and Documentation
# 
# | Resource | Link |
# |---|---|
# | ONS Census | *A potentially unsafe link has been removed* |
# | Census dataset explorer | [Create a custom dataset](https://www.ons.gov.uk/datasets/create) |
# | ONS API | [ONS Developer Hub](https://developer.ons.gov.uk/) |
# | Census API guidance | *A potentially unsafe link has been removed* |
# | Custom dataset API | [Create Census datasets using the API](https://developer.ons.gov.uk/createyourowndataset/) |
# 
# ## Input Data
# 
# The notebook ingests configured Census 2021 topic-summary datasets.
# 
# Potential subjects include:
# 
# - Population characteristics.
# - Age distribution.
# - Ethnic group.
# - General health.
# - Disability.
# - Economic activity.
# - Housing and household characteristics.
# 
# Dataset identifiers must be taken from the actual notebook configuration.
# 
# For example, ONS topic summaries use identifiers such as `TS008`.
# 
# ## Processing Responsibilities
# 
# 1. Retrieve configured Census datasets.
# 2. Validate dataset availability and API responses.
# 3. Preserve source geography identifiers.
# 4. Inspect source schemas.
# 5. Profile missing values and datatypes.
# 6. Apply technical conversions required for Spark compatibility.
# 7. Add ingestion metadata.
# 8. Store source observations in Bronze.
# 9. Record ingestion outcomes.
# 
# ## Output
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Source-file convention:**
# 
# `Files/bronze/ons_census_2021/`
# 
# ## Downstream Usage
# 
# Census data supports:
# 
# - Demographic profiling.
# - Population segmentation.
# - Geographic health inequality analysis.
# - Population vulnerability analysis.
# - Health inequality risk features.
# 
# ## Important Considerations
# 
# - Census 2021 is a reference-period dataset, not a current population estimate.
# - Census geography must be explicitly identified.
# - Different topic summaries may have different categories and dimensions.
# - Suppressed, missing or special values must retain their intended meaning.
# - Census data should not be treated as directly interchangeable with annual population estimates.
# 
# **Design principle:** Preserve demographic observations and their original geographic and statistical context.


# CELL ********************

# MAGIC %%configure -f
# MAGIC {
# MAGIC     "defaultLakehouse": {
# MAGIC         "name": "Lakehouse_Bronze",
# MAGIC         "id": "c45bfb22-d3cb-41c4-b27b-7a7cc039fbb6",
# MAGIC         "workspaceId": "8a5e4db9-30f6-4b1b-a9ab-eaaeed5605ee"
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import io
import json
import hashlib
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
import requests
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

DATASET_IDS = ["TS007", "TS008", "TS021", "TS037", "TS038"]
API_BASE = "https://api.beta.ons.gov.uk/v1"
EDITION = "2021"
DRY_RUN = False
SKIP_EXISTING_VERSION = True
BRONZE_TABLE = "ons_census_2021_raw"
MANIFEST_TABLE = "ons_census_2021_ingestion_manifest"
RAW_FOLDER = Path("/lakehouse/default/Files/bronze/ons_census_2021")
REQUEST_TIMEOUT = 90
MAX_DOWNLOAD_BYTES = 100 * 1024 * 1024
RUN_ID = str(uuid.uuid4())
INGESTED_AT = datetime.now(timezone.utc).isoformat()
print("Run:", RUN_ID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. API client with retry and validation
# 
# The API version is resolved dynamically; do not hard-code a version number or assume a particular geographic coverage.

# CELL ********************

session = requests.Session()
session.headers.update(
    {
        "User-Agent": "PopulationHealthIntelligence/1.0", 
        "Accept": "application/json, text/csv, */*"
    })

def get_response(url, stream=False):
    for attempt in range(4):
        try:
            r = session.get(url, timeout=REQUEST_TIMEOUT, stream=stream)
            if r.status_code in (429, 500, 502, 503, 504) and attempt < 3:
                r.close()
                time.sleep(2 ** attempt)
                continue
            r.raise_for_status()
            return r
        except requests.RequestException:
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)

def api_json(path):
    r = get_response(f"{API_BASE}{path}")
    try:
        return r.json()
    finally:
        r.close()

def published_version(dataset_id):
    obj = api_json(f"/datasets/{dataset_id}/editions/{EDITION}/versions?limit=100")
    versions = obj.get("items", [])
    published = [v for v in versions if v.get("state") == "published"]
    if not published:
        raise ValueError(f"No published versions returned for {dataset_id}: {obj}")
    latest = max(published, key=lambda x: int(x["version"]))
    detail = api_json(f"/datasets/{dataset_id}/editions/{EDITION}/versions/{latest['version']}")
    csv_url = detail.get("downloads", {}).get("csv", {}).get("href")
    if not csv_url or urlparse(csv_url).scheme != "https":
        raise ValueError(f"No valid HTTPS CSV download for {dataset_id}")
    return detail, csv_url


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Discover dataset versions and download links
# 
# This preview is useful for confirming dataset availability before ingestion. Some ONS datasets may have a different latest version or published coverage.

# CELL ********************

catalog = []
for dataset_id in DATASET_IDS:
    try:
        detail, url = published_version(dataset_id)
        catalog.append({"dataset_id": dataset_id, "edition": EDITION,
                        "version": int(detail["version"]), "csv_url": url,
                        "lowest_geography": detail.get("lowest_geography"),
                        "status": "READY", "error": None})
    except Exception as exc:
        catalog.append({"dataset_id": dataset_id, "edition": EDITION,
                        "version": None, "csv_url": None,
                        "lowest_geography": None, "status": "ERROR", "error": str(exc)})
display(pd.DataFrame(catalog))
if DRY_RUN:
    print("DRY_RUN enabled: no downloads or writes will occur")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Download original CSV bytes and preserve source files
# 
# Raw files are written to the attached Lakehouse under `Files/bronze/ons_census_2021/`. CSV content is preserved byte-for-byte. The SHA-256 digest records content identity.

# CELL ********************

def download_csv(url):
    r = get_response(url, stream=True)
    try:
        chunks, size = [], 0
        for chunk in r.iter_content(chunk_size=1024 * 1024):
            if chunk:
                size += len(chunk)
                if size > MAX_DOWNLOAD_BYTES:
                    raise ValueError(f"CSV exceeds limit of {MAX_DOWNLOAD_BYTES} bytes")
                chunks.append(chunk)
        data = b"".join(chunks)
        if not data:
            raise ValueError("Empty CSV download")
        return data
    finally:
        r.close()

def save_raw_csv(dataset_id, version, data, sha):
    folder = RAW_FOLDER / dataset_id / f"edition={EDITION}" / f"version={version}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{sha}.csv"
    if not path.exists():
        path.write_bytes(data)
    return str(path)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Convert source CSV into a schema-safe Bronze DataFrame
# 
# ONS CSV files may have different headers. To avoid unioning unrelated fields, the Bronze table uses a **long-form raw record** (`raw_record_json`) containing the original CSV header/value pairs, with the entire CSV separately retained in Lakehouse Files. No source values are converted to numeric types here.

# CELL ********************

BRONZE_SCHEMA = StructType([
    StructField("dataset_id", StringType(), False),
    StructField("edition", StringType(), False),
    StructField("source_version", StringType(), False),
    StructField("source_row_number", StringType(), False),
    StructField("raw_record_json", StringType(), True),
    StructField("source_url", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("source_sha256", StringType(), False),
    StructField("load_id", StringType(), False),
    StructField("ingestion_timestamp", StringType(), False),
])

def to_bronze_frame(data, item, source_path, sha):
    # Decode with BOM support; retain source text in raw file. Preserve empty strings.
    text = data.decode("utf-8-sig")
    import csv
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise ValueError("CSV has no header")
    if len(set(reader.fieldnames)) != len(reader.fieldnames):
        raise ValueError("CSV has duplicate headers; inspect raw file")
    rows = []
    for i, record in enumerate(reader, start=2):
        if None in record:
            raise ValueError(f"Malformed CSV with extra fields at line {i}")
        rows.append((item["dataset_id"], EDITION, str(item["version"]), str(i),
                     json.dumps(record, ensure_ascii=False), item["csv_url"],
                     source_path, sha, RUN_ID, INGESTED_AT))
    if not rows:
        raise ValueError("CSV has no data rows")
    return spark.createDataFrame(rows, BRONZE_SCHEMA), len(rows), reader.fieldnames

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Append to Bronze and record ingestion outcomes
# 
# The manifest provides run traceability. `SKIPPED` versions are not reloaded when `SKIP_EXISTING_VERSION=True`. Source-version checks are not transactional with writes, so run one instance at a time. If a write fails, inspect the Bronze table and manifest before retrying.

# CELL ********************

print("Current database:", spark.catalog.currentDatabase())

print("Spark application:", spark.sparkContext.applicationId)

spark.sql("SHOW DATABASES").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

MANIFEST_SCHEMA = StructType([
    StructField("load_id", StringType(), False),
    StructField("dataset_id", StringType(), False),
    StructField("edition", StringType(), False),
    StructField("source_version", StringType(), True),
    StructField("status", StringType(), False),
    StructField("row_count", StringType(), True),
    StructField("source_sha256", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("message", StringType(), True),
    StructField("ingestion_timestamp", StringType(), False),
])

def already_ingested(dataset_id, version):
    if not SKIP_EXISTING_VERSION or not spark.catalog.tableExists(MANIFEST_TABLE):
        return False
    m = spark.table(MANIFEST_TABLE)
    return m.filter((F.col("dataset_id") == dataset_id) &
                    (F.col("edition") == EDITION) &
                    (F.col("source_version") == str(version)) &
                    (F.col("status") == "SUCCESS")).limit(1).count() > 0

results = []
if not DRY_RUN:
    for item in catalog:
        dataset_id = item["dataset_id"]
        status, nrows, sha, path, message = "ERROR", None, None, None, ""
        try:
            if item["status"] != "READY":
                raise ValueError(item["error"])
            version = item["version"]
            if already_ingested(dataset_id, version):
                status, message = "SKIPPED", "Published version already ingested"
            else:
                data = download_csv(item["csv_url"])
                sha = hashlib.sha256(data).hexdigest()
                path = save_raw_csv(dataset_id, version, data, sha)
                bronze, nrows, headers = to_bronze_frame(data, item, path, sha)
                bronze.write.format("delta").mode("append").saveAsTable(BRONZE_TABLE)
                status, message = "SUCCESS", f"Source columns: {len(headers)}"
        except Exception as exc:
            message = f"{type(exc).__name__}: {exc}"
        result = (RUN_ID, dataset_id, EDITION,
                  str(item["version"]) if item["version"] is not None else None,
                  status, str(nrows) if nrows is not None else None,
                  sha, path, message[:2000], INGESTED_AT)
        results.append(result)
        # Persist each result so completed datasets have an audit trail.
        spark.createDataFrame([result], MANIFEST_SCHEMA).write.format("delta").mode("append").saveAsTable(MANIFEST_TABLE)
        print(dataset_id, status, nrows, message)
    display(spark.createDataFrame(results, MANIFEST_SCHEMA))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Validate the completed ingestion
# 
# Check the manifest, source versions and a sample of raw observations. This is an ingestion sanity check, not the full Bronze quality notebook.

# CELL ********************

if not DRY_RUN and spark.catalog.tableExists(BRONZE_TABLE):
    b = spark.table(BRONZE_TABLE)
    display(b.groupBy("dataset_id", "edition", "source_version", "load_id")
             .agg(F.count("*").alias("rows"))
             .orderBy("dataset_id", "source_version"))
    display(b.select("dataset_id", "source_row_number", "raw_record_json").limit(10))
    failed = [r for r in results if r[4] == "ERROR"]
    if failed:
        print(f"WARNING: {len(failed)} dataset(s) failed. Inspect manifest and retry selectively.")
else:
    print("No Bronze validation required in dry-run mode, or Bronze table does not exist")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Silver hand-off and data modelling notes
# 
# - Parse `raw_record_json` using the **dataset-specific** CSV schema in Silver. Do not union unrelated topic columns into one wide table.
# - Extract geography code, topic category and count for each dataset, then normalise into a fact table keyed by **dataset, geography, category and Census year**.
# - Use the correct ONS 2021 geographic boundaries/crosswalks when joining OHID Fingertips data; do not join on area names.
# - Census 2021 is a historical snapshot, not an annually updated population denominator. For later years, use appropriate ONS population estimates where needed.
# - Small-area Census figures may be perturbed for disclosure control; do not assume component counts always sum exactly to totals.
# - If a dataset fails because a published edition/version is unavailable, inspect the discovery output and replace it with a verified ONS dataset identifier.
# 
# **Sources:**
# - ONS datasets: https://www.ons.gov.uk/datasets
# - ONS Census custom datasets: https://developer.ons.gov.uk/createyourowndataset/
# - ONS Census 2021 bulk files: https://www.nomisweb.co.uk/census/2021/bulk


# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
