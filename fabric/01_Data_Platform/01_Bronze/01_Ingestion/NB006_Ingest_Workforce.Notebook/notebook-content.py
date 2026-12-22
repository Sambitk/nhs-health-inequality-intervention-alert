# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "c45bfb22-d3cb-41c4-b27b-7a7cc039fbb6",
# META       "default_lakehouse_name": "Lakehouse_Bronze",
# META       "default_lakehouse_workspace_id": "8a5e4db9-30f6-4b1b-a9ab-eaaeed5605ee",
# META       "known_lakehouses": [
# META         {
# META           "id": "c45bfb22-d3cb-41c4-b27b-7a7cc039fbb6"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB006 | Bronze Ingestion: NHS Workforce Statistics
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Source:** NHS England  
# **Dataset:** NHS Workforce Statistics  
# **Notebook:** `NB006_Ingest_Workforce`
# 
# ## Purpose
# 
# This notebook ingests published NHS workforce statistics into Microsoft Fabric.
# 
# Workforce information provides context for understanding healthcare capacity, staffing distribution and potential differences in service resources across geographical areas.
# 
# It supports the platform's broader objective of combining population health needs with healthcare resource information.
# 
# ## Source Data and Documentation
# 
# | Resource | Link |
# |---|---|
# | Workforce statistics | [NHS Workforce Statistics](https://digital.nhs.uk/data-and-information/publications/statistical/nhs-workforce-statistics/january-2026) |
# | Example publication | [NHS Workforce Statistics, January 2026](https://digital.nhs.uk/data-and-information/publications/statistical/nhs-workforce-statistics/january-2026) |
# 
# ## Input Data
# 
# The notebook ingests the configured NHS workforce publication files.
# 
# Depending on the selected dataset, fields may include:
# 
# - Organisation identifier.
# - Reporting period.
# - Staff group.
# - Headcount.
# - Full-time equivalent (FTE).
# - Organisational or regional geography.
# 
# ## Processing Responsibilities
# 
# 1. Read the configured workforce source.
# 2. Validate source file availability.
# 3. Inspect source schema and datatypes.
# 4. Validate required workforce fields.
# 5. Preserve organisational identifiers.
# 6. Profile missing or invalid values.
# 7. Add ingestion metadata.
# 8. Write source records into Bronze.
# 9. Record ingestion outcomes.
# 
# ## Output
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Expected content:** NHS workforce observations with source reporting periods, staff classifications and organisational identifiers.
# 
# ## Downstream Usage
# 
# Workforce data supports:
# 
# - Healthcare resource analysis.
# - Workforce capacity comparisons.
# - Workforce trend analysis.
# - Population-to-workforce ratios.
# - Healthcare capacity forecasting.
# 
# ## Important Considerations
# 
# - Headcount and FTE are different measures.
# - Staff groups and classifications may change over time.
# - Organisational boundaries may change.
# - Hospital and Community Health Services workforce statistics do not cover all primary-care staff.
# - Workforce figures should not automatically be interpreted as available clinical capacity.
# - Organisation-level data must be mapped carefully before geographical comparisons.
# 
# **Design principle:** Preserve workforce measures and organisational classifications before integrating them with population-health data.


# MARKDOWN ********************

# ## Import Libraries


# CELL ********************

import io
import re
import uuid
import hashlib
import requests
import pandas as pd
import numpy as np

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Configure ingestion parameter
# 
# The publication provides downloadable CSV resources, but their exact URLs depend on the reporting period.

# CELL ********************

# --------------------------------------------------
# NB006 - Workforce ingestion configuration
# --------------------------------------------------

SOURCE_NAME = "NHS_England_General_Practice_Workforce"

SOURCE_PAGE = (
    "https://digital.nhs.uk/data-and-information/"
    "publications/statistical/"
    "general-and-personal-medical-services"
)

# Paste the direct practice-level aggregate CSV URL
# from the selected monthly publication.
WORKFORCE_DOWNLOAD_URL = "https://files.digital.nhs.uk/78/760FF2/GPWPracticeCSV.092026.zip"

# Reporting period represented by the source file
REPORTING_PERIOD = "2026-09"

# Destination
BRONZE_TABLE = "workforce_raw"

# Ingestion metadata
INGESTION_ID = str(uuid.uuid4())

INGESTION_TIMESTAMP = datetime.now(
    timezone.utc
).replace(tzinfo=None)

REQUEST_TIMEOUT = 120

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Download workforce data

# CELL ********************

# --------------------------------------------------
# Download workforce dataset
# --------------------------------------------------

if not WORKFORCE_DOWNLOAD_URL:
    raise ValueError(
        "WORKFORCE_DOWNLOAD_URL must contain "
        "the direct NHS workforce CSV URL."
    )

headers = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "text/csv,application/octet-stream,*/*"
}

response = requests.get(
    WORKFORCE_DOWNLOAD_URL,
    headers=headers,
    timeout=REQUEST_TIMEOUT
)

response.raise_for_status()

content_type = response.headers.get(
    "Content-Type", ""
).lower()

file_content = response.content

if not file_content:
    raise ValueError("Downloaded workforce file is empty.")

# CSV signature check: reject obvious HTML responses
if (
    "text/html" in content_type
    or file_content.lstrip().lower().startswith(
        (b"<!doctype html", b"<html")
    )
):
    raise ValueError(
        "The URL returned HTML instead of a CSV file."
    )

SOURCE_FILE_HASH = hashlib.sha256(
    file_content
).hexdigest()

print("Download successful")
print("Content type:", content_type)
print("File size:", len(file_content))
print("SHA256:", SOURCE_FILE_HASH)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load CSV into Pandas
# 
# Preserve source values as strings.

# CELL ********************

# --------------------------------------------------
# Section 4: Extract and load workforce CSV
# --------------------------------------------------

import zipfile
import io
import pandas as pd

# Open downloaded ZIP
zip_buffer = io.BytesIO(file_content)

with zipfile.ZipFile(zip_buffer) as z:

    # Identify CSV files
    csv_files = [
        name for name in z.namelist()
        if name.lower().endswith(".csv")
        and not name.startswith("__MACOSX/")
    ]

    print("Available CSV files:")

    for index, filename in enumerate(csv_files):
        print(f"{index}: {filename}")

    if not csv_files:
        raise ValueError(
            "No CSV files found in the ZIP archive."
        )

    # Select the required CSV file
    # Set this index after reviewing the printed filenames
    SELECTED_CSV_INDEX = 0

    selected_csv = csv_files[SELECTED_CSV_INDEX]

    print(f"\nSelected CSV: {selected_csv}")

    # Read selected CSV
    with z.open(selected_csv) as csv_file:

        workforce_df = pd.read_csv(
            csv_file,
            dtype=str,
            encoding="utf-8-sig",
            low_memory=False
        )

print("\nDataset loaded successfully.")

print("Rows:", len(workforce_df))
print("Columns:", len(workforce_df.columns))

display(workforce_df.head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Inspect Source Data

# CELL ********************

# --------------------------------------------------
# Source inspection
# --------------------------------------------------

print("Dataset shape:")
print(workforce_df.shape)

print("\nColumn names:")
print(workforce_df.columns.tolist())

print("\nData types:")
print(workforce_df.dtypes)

print("\nMissing values:")
print(
    workforce_df.isna().sum()
    .sort_values(ascending=False)
)

print("\nDuplicate rows:")
print(workforce_df.duplicated().sum())

print("\nSample records:")
display(workforce_df.head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Inspect Column-level character

# CELL ********************

# --------------------------------------------------
# Column profiling
# --------------------------------------------------

profile_df = pd.DataFrame({
    "column_name": workforce_df.columns,
    "data_type": workforce_df.dtypes.astype(str).values,
    "non_null_count": workforce_df.notna().sum().values,
    "null_count": workforce_df.isna().sum().values,
    "distinct_count": workforce_df.nunique(
        dropna=True
    ).values
})

profile_df["null_percentage"] = (
    profile_df["null_count"]
    / max(len(workforce_df), 1)
    * 100
).round(2)

display(profile_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Source Data
# 


# CELL ********************

# --------------------------------------------------
# Validate source dataset
# --------------------------------------------------

validation_errors = []

if workforce_df.empty:
    validation_errors.append(
        "Workforce dataset contains no records."
    )

if len(workforce_df.columns) == 0:
    validation_errors.append(
        "Workforce dataset contains no columns."
    )

if workforce_df.columns.duplicated().any():
    validation_errors.append(
        "Duplicate column names detected."
    )

if workforce_df.isna().all().all():
    validation_errors.append(
        "All source values are missing."
    )

if validation_errors:
    raise ValueError(
        "Source validation failed: "
        + "; ".join(validation_errors)
    )

print("Source validation successful.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Standardise column names

# CELL ********************

# --------------------------------------------------
# Standardise column names
# --------------------------------------------------

original_columns = workforce_df.columns.tolist()

def standardise_column_name(column_name):

    column_name = str(column_name).strip().lower()

    column_name = re.sub(
        r"[^a-z0-9]+",
        "_",
        column_name
    )

    column_name = column_name.strip("_")

    return column_name or "unnamed_column"


standardised_columns = [
    standardise_column_name(col)
    for col in original_columns
]

# Resolve collisions after normalisation
seen = {}
unique_columns = []

for col in standardised_columns:

    count = seen.get(col, 0) + 1
    seen[col] = count

    unique_columns.append(
        col if count == 1 else f"{col}_{count}"
    )

column_mapping = dict(
    zip(original_columns, unique_columns)
)

workforce_df.columns = unique_columns

print("Column mapping:")

for original, standardised in zip(
    original_columns,
    unique_columns
):
    print(f"{original} -> {standardised}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Add ingestion metadata
# 
# For traceability and auditability

# CELL ********************

# --------------------------------------------------
# Add ingestion metadata
# --------------------------------------------------

workforce_df["ingestion_id"] = INGESTION_ID

workforce_df["ingestion_timestamp"] = (
    INGESTION_TIMESTAMP.isoformat()
)

workforce_df["source_name"] = SOURCE_NAME

workforce_df["source_url"] = WORKFORCE_DOWNLOAD_URL

workforce_df["source_file_hash"] = SOURCE_FILE_HASH

workforce_df["reporting_period"] = REPORTING_PERIOD

print("Metadata added successfully.")

display(workforce_df.head(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Prepare data for Spark

# CELL ********************

# --------------------------------------------------
# Prepare Pandas DataFrame for Spark
# --------------------------------------------------

# Replace Pandas missing values with Python None
workforce_df = workforce_df.astype(object)

workforce_df = workforce_df.where(
    pd.notna(workforce_df),
    None
)

# Explicit Spark schema
spark_schema = StructType([
    StructField(
        column_name,
        StringType(),
        True
    )
    for column_name in workforce_df.columns
])

# Convert to Spark
spark_df = spark.createDataFrame(
    workforce_df,
    schema=spark_schema
)

print("Spark conversion successful.")

spark_df.printSchema()

display(spark_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Spark DataFrame

# CELL ********************

# --------------------------------------------------
# Validate Spark DataFrame
# --------------------------------------------------

spark_record_count = spark_df.count()

spark_column_count = len(spark_df.columns)

print("Spark rows:", spark_record_count)

print("Spark columns:", spark_column_count)

if spark_record_count == 0:
    raise ValueError(
        "Spark DataFrame contains no records."
    )

if spark_column_count == 0:
    raise ValueError(
        "Spark DataFrame contains no columns."
    )

print("Spark validation successful.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write to Bronze Lakehouse

# CELL ********************

# --------------------------------------------------
# Check for previously ingested source file
# --------------------------------------------------

TABLE_NAME = BRONZE_TABLE

table_exists = spark.catalog.tableExists(
    TABLE_NAME
)

already_ingested = False

if table_exists:

    existing_df = spark.table(TABLE_NAME)

    if "source_file_hash" not in existing_df.columns:
        raise ValueError(
            "Existing Bronze table lacks "
            "source_file_hash. Migration required."
        )

    already_ingested = (
        existing_df
        .filter(
            F.col("source_file_hash")
            == SOURCE_FILE_HASH
        )
        .limit(1)
        .count() > 0
    )

print("Table exists:", table_exists)

print("Already ingested:", already_ingested)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write Records

# CELL ********************

# --------------------------------------------------
# Write workforce records to Bronze
# --------------------------------------------------

if already_ingested:

    print(
        "Source file already ingested. "
        "Skipping duplicate load."
    )

    INGESTION_STATUS = "SKIPPED"

    RECORDS_INGESTED = 0

else:

    (
        spark_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(BRONZE_TABLE)
    )

    INGESTION_STATUS = "SUCCESS"

    RECORDS_INGESTED = spark_record_count

    print(
        f"Successfully ingested "
        f"{RECORDS_INGESTED} records "
        f"into {BRONZE_TABLE}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Record Ingestion outcome

# CELL ********************

# --------------------------------------------------
# Record ingestion outcome
# --------------------------------------------------

from pyspark.sql import functions as F

audit_data = [{
    "ingestion_id": INGESTION_ID,
    "source_name": SOURCE_NAME,
    "source_url": WORKFORCE_DOWNLOAD_URL,
    "target_table": BRONZE_TABLE,
    "reporting_period": REPORTING_PERIOD,
    "source_file_hash": SOURCE_FILE_HASH,
    "ingestion_timestamp": INGESTION_TIMESTAMP,
    "ingestion_status": INGESTION_STATUS,
    "records_ingested": RECORDS_INGESTED
}]

audit_df = spark.createDataFrame(audit_data)

# Match the existing Delta table schema
if spark.catalog.tableExists("ingestion_audit"):

    existing_schema = spark.table(
        "ingestion_audit"
    ).schema

    for field in existing_schema.fields:

        if field.name in audit_df.columns:

            audit_df = audit_df.withColumn(
                field.name,
                F.col(field.name).cast(field.dataType)
            )

# Append audit record
(
    audit_df.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("ingestion_audit")
)

print("Ingestion audit recorded successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Verify Bronze Ingestion

# CELL ********************

# --------------------------------------------------
# Verify Bronze table
# --------------------------------------------------

bronze_df = spark.table(
    BRONZE_TABLE
)

print("Total Bronze records:")
print(bronze_df.count())

print("Bronze schema:")
bronze_df.printSchema()

print("Reporting periods:")

display(
    bronze_df
    .groupBy("reporting_period")
    .count()
    .orderBy("reporting_period")
)

print("Sample records:")

display(
    bronze_df.limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
