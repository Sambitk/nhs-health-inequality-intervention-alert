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

# # NB005 | Bronze Ingestion: Quality and Outcomes Framework
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Source:** NHS England  
# **Dataset:** Quality and Outcomes Framework (QOF)  
# **Notebook:** `NB005_Ingest_QOF`
# 
# ## Purpose
# 
# This notebook ingests publicly available Quality and Outcomes Framework data into Microsoft Fabric.
# 
# QOF provides information about recorded disease prevalence and achievement against selected clinical and public-health indicators in general practice.
# 
# The dataset supports analysis of population health needs and variation in recorded primary-care outcomes.
# 
# ## Source Data and Documentation
# 
# | Resource | Link |
# |---|---|
# | QOF online database | [NHS QOF Database](https://qof.digital.nhs.uk/index.asp) |
# | QOF publication | [QOF 2025–26](https://digital.nhs.uk/data-and-information/publications/statistical/quality-and-outcomes-framework-achievement-prevalence-and-exceptions-data/2025-26) |
# | Technical documentation | [QOF Technical Annex](https://digital.nhs.uk/data-and-information/publications/statistical/quality-and-outcomes-framework-achievement-prevalence-and-exceptions-data/2025-26/technical-annex) |
# 
# ## Input Data
# 
# The notebook ingests the configured QOF publication files.
# 
# Depending on the selected dataset, records may contain:
# 
# - GP practice identifiers.
# - Reporting year.
# - Clinical indicator identifiers.
# - Disease prevalence.
# - Achievement measures.
# - Personalised care adjustments.
# - Organisational geography.
# 
# ## Processing Responsibilities
# 
# 1. Read the configured QOF source.
# 2. Validate source availability and file format.
# 3. Inspect source columns and datatypes.
# 4. Preserve GP practice identifiers.
# 5. Validate required reporting fields.
# 6. Profile missing values.
# 7. Apply technical schema adjustments.
# 8. Add ingestion metadata.
# 9. Write the source data into Bronze.
# 10. Record ingestion outcomes.
# 
# ## Output
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Expected content:** QOF source records with reporting-period and organisational identifiers.
# 
# ## Downstream Usage
# 
# QOF data supports:
# 
# - Analysis of recorded chronic disease prevalence.
# - Primary-care variation analysis.
# - Health inequality modelling.
# - Population-health risk assessment.
# - Identification of areas requiring further investigation.
# 
# ## Important Considerations
# 
# - QOF recorded prevalence is not necessarily equivalent to true disease prevalence.
# - Indicator definitions can change between reporting years.
# - Practice participation and organisational boundaries may change.
# - Achievement indicators require careful interpretation.
# - Personalised care adjustments must not be confused with missing observations.
# 
# **Design principle:** Preserve QOF clinical and organisational context before integrating it with wider population-health datasets.


# MARKDOWN ********************

# ## Import Libraries

# CELL ********************

import io
import re
import json
import uuid
import zipfile
import hashlib
import requests
import pandas as pd
import numpy as np

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Configuration
# The publication distributes raw CSV files through its Resources section. Rather than inventing a download endpoint, configure the direct download URL obtained from that section.

# CELL ********************

# ==========================================================
# NB005 - QOF ingestion configuration
# ==========================================================

SOURCE_NAME = "NHS_England_QOF"
REPORTING_YEAR = "2024-25"

SOURCE_PAGE = (
    "https://digital.nhs.uk/data-and-information/"
    "publications/statistical/"
    "quality-and-outcomes-framework-achievement-"
    "prevalence-and-exceptions-data/2024-25"
)

# Paste the actual Raw data download URL from Resources.
# Supported formats: ZIP or CSV.
QOF_DOWNLOAD_URL = "https://files.digital.nhs.uk/95/4708D7/QOF2425.zip"

BRONZE_LAKEHOUSE = "Lakehouse_Bronze"

INGESTION_ID = str(uuid.uuid4())
INGESTED_AT = datetime.now(timezone.utc).isoformat()

REQUEST_TIMEOUT = 180

# Keep the source files separate in Bronze.
TABLE_PREFIX = "qof"

print("Source Page: ", SOURCE_PAGE)
print("Ingestion ID:", INGESTION_ID)
print("Reporting year:", REPORTING_YEAR)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Download QOF data

# CELL ********************

# ==========================================================
# Download source files
# ==========================================================

if not QOF_DOWNLOAD_URL:
    raise ValueError(
        "Configure QOF_DOWNLOAD_URL using the official "
        "publication's Resources section."
    )

session = requests.Session()

session.headers.update({
    "User-Agent": "Mozilla/5.0",
    "Accept": "text/csv,application/zip,application/octet-stream"
})

response = session.get(
    QOF_DOWNLOAD_URL,
    timeout=REQUEST_TIMEOUT
)

response.raise_for_status()

content = response.content

if not content:
    raise ValueError("Downloaded QOF file is empty.")

SOURCE_SHA256 = hashlib.sha256(content).hexdigest()

print("Downloaded bytes:", len(content))
print("SHA256:", SOURCE_SHA256)
print("Content type:", response.headers.get("Content-Type"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Extract source files
# The raw download may contain multiple CSV files. We should preserve their individual identities rather than combining files with different schemas.

# CELL ********************

# ==========================================================
# Extract CSV files
# ==========================================================

source_files = {}

if zipfile.is_zipfile(io.BytesIO(content)):

    with zipfile.ZipFile(io.BytesIO(content)) as archive:

        for file_name in archive.namelist():

            if file_name.lower().endswith(".csv"):

                if file_name.startswith("__MACOSX/"):
                    continue

                source_files[file_name] = archive.read(file_name)

else:

    if content[:100].lstrip().lower().startswith(
        (b"<!doctype html", b"<html")
    ):
        raise ValueError(
            "Download returned HTML rather than a QOF dataset."
        )

    source_files["qof_download.csv"] = content

print("CSV files discovered:")

for file_name in source_files:
    print(file_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Inspect source datasets
# Before applying transformations, inspect each CSV independently

# CELL ********************

# ==========================================================
# Inspect source datasets
# ==========================================================

def read_source_csv(file_content):

    return pd.read_csv(
        io.BytesIO(file_content),
        dtype=str,
        encoding="utf-8-sig",
        low_memory=False
    )


source_dataframes = {}

for file_name, file_content in source_files.items():

    df = read_source_csv(file_content)

    source_dataframes[file_name] = df

    print("\nFile:", file_name)
    print("Rows:", len(df))
    print("Columns:", len(df.columns))
    print("Column names:", df.columns.tolist())

    display(df.head(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate source data
# Bronze validation should identify structural problems without unnecessarily modifying source values

# CELL ********************

# ==========================================================
# Validate source data
# ==========================================================

validation_results = []

for file_name, df in source_dataframes.items():

    duplicate_columns = df.columns[
        df.columns.duplicated()
    ].tolist()

    result = {
        "file_name": file_name,
        "row_count": len(df),
        "column_count": len(df.columns),
        "duplicate_columns": duplicate_columns,
        "empty_dataset": df.empty,
        "all_null_columns": [
            col for col in df.columns
            if df[col].isna().all()
        ]
    }

    validation_results.append(result)

validation_df = pd.DataFrame(validation_results)

display(validation_df)

if validation_df["empty_dataset"].any():
    raise ValueError("One or more source datasets are empty.")

if validation_df["duplicate_columns"].apply(bool).any():
    raise ValueError("Duplicate column names detected.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Standardise Column names
# 
# Spark and Delta tables work more reliably with predictable column names.
# We will standardise column names but preserve the original names in metadata.

# CELL ********************

# ==========================================================
# Standardise column names
# ==========================================================

def standardise_column_name(column):

    column = column.strip().lower()

    column = re.sub(r"[^a-zA-Z0-9_]", "_", column)

    column = re.sub(r"_+", "_", column)

    return column.strip("_")


def standardise_columns(df):

    df = df.copy()

    original_columns = df.columns.tolist()

    standard_columns = [
        standardise_column_name(col)
        for col in original_columns
    ]

    if len(standard_columns) != len(set(standard_columns)):
        raise ValueError(
            "Column name collision after standardisation."
        )

    if any(not col for col in standard_columns):
        raise ValueError("Invalid empty column name.")

    df.columns = standard_columns

    mapping = dict(zip(original_columns, standard_columns))

    return df, mapping


processed_dataframes = {}
column_mappings = {}

for file_name, df in source_dataframes.items():

    processed_df, mapping = standardise_columns(df)

    processed_dataframes[file_name] = processed_df
    column_mappings[file_name] = mapping

    print(file_name)
    print(json.dumps(mapping, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Handle null values
# 
# All source fields will initially remain strings.

# CELL ********************

# ==========================================================
# Prepare source data for Spark
# ==========================================================

def prepare_for_spark(df):

    df = df.copy()

    # Replace Pandas missing values with Python None.
    df = df.astype(object).where(pd.notna(df), None)

    return df


for file_name in processed_dataframes:

    processed_dataframes[file_name] = prepare_for_spark(
        processed_dataframes[file_name]
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Create Spark DataFrames
# 
# We will explicitly define all source columns as strings.

# CELL ********************

# ==========================================================
# Convert to Spark DataFrames
# ==========================================================

spark_dataframes = {}

for file_name, pandas_df in processed_dataframes.items():

    schema = StructType([
        StructField(
            column,
            StringType(),
            True
        )
        for column in pandas_df.columns
    ])

    records = list(
        pandas_df.itertuples(index=False, name=None)
    )

    spark_df = spark.createDataFrame(
        records,
        schema=schema
    )

    spark_df = (
        spark_df
        .withColumn(
            "_source_name",
            F.lit(SOURCE_NAME)
        )
        .withColumn(
            "_source_file",
            F.lit(file_name)
        )
        .withColumn(
            "_reporting_year",
            F.lit(REPORTING_YEAR)
        )
        .withColumn(
            "_ingestion_id",
            F.lit(INGESTION_ID)
        )
        .withColumn(
            "_ingested_at",
            F.current_timestamp()
        )
    )

    spark_dataframes[file_name] = spark_df

    print(file_name)
    spark_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Generate Bronze table names
# 
# We should avoid placing all QOF data into a single table because the source files represent different entities

# CELL ********************

# ==========================================================
# Generate destination table names
# ==========================================================

def generate_table_name(file_name):

    base_name = file_name.split("/")[-1]

    base_name = re.sub(
        r"\.csv$",
        "",
        base_name,
        flags=re.IGNORECASE
    )

    base_name = standardise_column_name(base_name)

    return f"{TABLE_PREFIX}_{base_name}_raw"


table_mappings = {}

for file_name in spark_dataframes:

    table_name = generate_table_name(file_name)

    if table_name in table_mappings.values():
        raise ValueError(
            f"Duplicate destination table: {table_name}"
        )

    table_mappings[file_name] = table_name

    print(file_name, "->", table_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write to Bronze Lakehouse


# CELL ********************

# ==========================================================
# Write QOF data to Bronze
# ==========================================================

ingestion_outcomes = []

for file_name, spark_df in spark_dataframes.items():

    table_name = table_mappings[file_name]

    try:

        (
            spark_df.write
            .format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"_reporting_year = '{REPORTING_YEAR}'"
            )
            .saveAsTable(table_name)
        )

        ingestion_outcomes.append({
            "source_file": file_name,
            "destination_table": table_name,
            "row_count": spark_df.count(),
            "status": "SUCCESS",
            "error": None
        })

        print("SUCCESS:", table_name)

    except Exception as error:

        ingestion_outcomes.append({
            "source_file": file_name,
            "destination_table": table_name,
            "row_count": None,
            "status": "FAILED",
            "error": str(error)
        })

        print("FAILED:", table_name, str(error))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Record Ingestion outcomes

# CELL ********************

# ==========================================================
# Cell 12 - Record ingestion outcomes
# ==========================================================

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

# Create audit DataFrame
audit_df = pd.DataFrame(ingestion_outcomes)

audit_df["ingestion_id"] = INGESTION_ID
audit_df["source_name"] = SOURCE_NAME
audit_df["reporting_year"] = REPORTING_YEAR
audit_df["source_url"] = QOF_DOWNLOAD_URL
audit_df["source_sha256"] = SOURCE_SHA256
audit_df["ingested_at"] = INGESTED_AT

display(audit_df)

# ----------------------------------------------------------
# Define explicit schema
# ----------------------------------------------------------

audit_schema = StructType([
    StructField("source_file", StringType(), True),
    StructField("destination_table", StringType(), True),
    StructField("row_count", LongType(), True),
    StructField("status", StringType(), True),
    StructField("error", StringType(), True),
    StructField("ingestion_id", StringType(), True),
    StructField("source_name", StringType(), True),
    StructField("reporting_year", StringType(), True),
    StructField("source_url", StringType(), True),
    StructField("source_sha256", StringType(), True),
    StructField("ingested_at", StringType(), True)
])

# ----------------------------------------------------------
# Prepare records
# ----------------------------------------------------------

audit_df = audit_df.astype(object).where(
    pd.notna(audit_df),
    None
)

audit_df["row_count"] = audit_df["row_count"].apply(
    lambda x: int(x) if x is not None else None
)

# Ensure records follow schema column order
audit_records = [
    tuple(row)
    for row in audit_df[
        audit_schema.fieldNames()
    ].itertuples(index=False, name=None)
]

# ----------------------------------------------------------
# Convert to Spark
# ----------------------------------------------------------

audit_spark_df = spark.createDataFrame(
    audit_records,
    schema=audit_schema
)

display(audit_spark_df)

# ----------------------------------------------------------
# Write ingestion audit
# ----------------------------------------------------------

(
    audit_spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("qof_ingestion_audit")
)

# ----------------------------------------------------------
# Check ingestion status
# ----------------------------------------------------------

if (audit_df["status"] == "FAILED").any():
    raise RuntimeError(
        "QOF ingestion completed with one or more failures."
    )

print("QOF ingestion audit recorded successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Verify Ingestion

# CELL ********************

# ==========================================================
# Verify Bronze tables
# ==========================================================

for file_name, table_name in table_mappings.items():

    print("\nTable:", table_name)

    df = spark.table(table_name)

    df.filter(
        F.col("_reporting_year") == REPORTING_YEAR
    ).groupBy("_reporting_year").count().show()

    display(
        df.filter(
            F.col("_reporting_year") == REPORTING_YEAR
        ).limit(10)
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
