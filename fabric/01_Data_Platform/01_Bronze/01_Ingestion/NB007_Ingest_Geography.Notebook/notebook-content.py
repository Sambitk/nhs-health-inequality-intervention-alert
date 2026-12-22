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

# # NB007 | Bronze Ingestion: ONS Geography Lookup
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Source:** Office for National Statistics  
# **Dataset:** ONS Geography Lookup  
# **Notebook:** `NB007_Ingest_Geography`
# 
# ## Purpose
# 
# This notebook ingests official ONS geographical reference data into Microsoft Fabric.
# 
# Geographical reference data enables datasets from different sources to be related using consistent geographic identifiers.
# 
# It provides the foundation for integrating Census, deprivation, population and public-health indicators.
# 
# ## Source Data and Documentation
# 
# | Resource | Link |
# |---|---|
# | ONS Geography Portal | *A potentially unsafe link has been removed* |
# | Geography lookup | [OA 2021 to LSOA, MSOA and LAD Exact-Fit Lookup](https://geoportal.statistics.gov.uk/datasets/b9ca90c10aaa4b8d9791e9859a38ca67_0/explore) |
# 
# ## Input Data
# 
# The notebook reads the configured ONS geography CSV from the Bronze Lakehouse.
# 
# **Expected source location:**
# 
# `Files/bronze/ons_geography/ons_geography_lookup_2021.csv`
# 
# The recommended ONS lookup contains geographical identifiers including:
# 
# - `OA21CD`
# - `LSOA21CD`
# - `MSOA21CD`
# - `LAD22CD`
# 
# The actual column names and geographic reference years must be validated against the uploaded file.
# 
# ## Processing Responsibilities
# 
# 1. Read the geography lookup CSV.
# 2. Validate source file availability.
# 3. Profile source columns and datatypes.
# 4. Normalise column names for Spark compatibility.
# 5. Identify geography code columns.
# 6. Validate identifier formats.
# 7. Check geographical relationships.
# 8. Preserve original geographical records.
# 9. Add ingestion metadata.
# 10. Calculate source file hash.
# 11. Write records into Bronze.
# 12. Verify source and target counts.
# 13. Record ingestion outcomes.
# 
# ## Output
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Delta table:** `geography_lookup_raw`
# 
# **Audit table:** `ingestion_audit`
# 
# ## Downstream Usage
# 
# Geography data supports:
# 
# - Geographic harmonisation.
# - Census and deprivation integration.
# - Population-health comparisons.
# - Geographic dimensional modelling.
# - Health inequality analysis.
# - Regional and local authority reporting.
# 
# ## Important Considerations
# 
# - LSOA, MSOA and LAD reference years must be preserved.
# - The same LSOA may appear in multiple source rows because the lookup is at Output Area level.
# - Do not remove valid source duplicates in Bronze.
# - Do not assume all geographical datasets use identical boundaries.
# - NHS organisational geographies require separate reference mappings.
# - Geographic harmonisation belongs in Silver.
# 
# **Design principle:** Preserve official geographic relationships and their reference years to support accurate downstream integration.


# MARKDOWN ********************

# ## Import Libraries

# CELL ********************

import os
import re
import uuid
import hashlib
import traceback

import pandas as pd
import numpy as np

from datetime import datetime, timezone

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

from delta.tables import DeltaTable

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Configurations
# 


# CELL ********************

# ============================================================
# Configuration
# ============================================================

NOTEBOOK_NAME = "NB007_Ingest_Geography"

SOURCE_SYSTEM = "ONS"

DATASET_NAME = "ONS_Geography_Lookup_2021"

TARGET_TABLE = "geography_lookup_raw"

AUDIT_TABLE = "ingestion_audit"

GEOGRAPHY_FILE_PATH = (
    "/lakehouse/default/Files/bronze/"
    "ons_geography/ons_geography_lookup_2021.csv"
)

INGESTION_ID = str(uuid.uuid4())

INGESTION_TIMESTAMP = datetime.now(timezone.utc)

print("Notebook:", NOTEBOOK_NAME)
print("Dataset:", DATASET_NAME)
print("Target table:", TARGET_TABLE)
print("Source file:", GEOGRAPHY_FILE_PATH)
print("Ingestion ID:", INGESTION_ID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Initialize ingestion state

# CELL ********************

ingestion_status = "STARTED"
ingestion_error = None

source_row_count = 0
target_row_count = 0

geography_df = None
spark_df = None

source_hash = None

print("Ingestion state initialised.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Define Audit function

# CELL ********************

# ============================================================
# Compatible with existing ingestion_audit schema
# ============================================================

AUDIT_TABLE = "ingestion_audit"


audit_schema = StructType([
    StructField("ingestion_id", StringType(), True),
    StructField("notebook_name", StringType(), True),
    StructField("dataset_id", StringType(), True),
    StructField("source_name", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("record_count", LongType(), True),
    StructField("status", StringType(), True),
    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("ingestion_status", StringType(), True),
    StructField("records_ingested", LongType(), True),
    StructField("reporting_period", StringType(), True),
    StructField("source_file_hash", StringType(), True),
    StructField("source_url", StringType(), True)
])


def record_ingestion_outcome(
    status,
    error_message=None
):
    """
    Records ingestion outcome using the existing
    Bronze ingestion_audit table.

    Uses MERGE to avoid duplicate audit records
    for the same ingestion_id.
    """

    audit_timestamp = datetime.now(
        timezone.utc
    ).replace(tzinfo=None)

    audit_record = [(
        INGESTION_ID,
        NOTEBOOK_NAME,
        DATASET_NAME,
        SOURCE_SYSTEM,
        TARGET_TABLE,
        int(source_row_count),
        status,
        audit_timestamp,
        status,
        int(target_row_count),
        "2021",
        source_hash,
        GEOGRAPHY_FILE_PATH
    )]

    audit_df = spark.createDataFrame(
        audit_record,
        schema=audit_schema
    )

    # Ensure the audit table already exists.
    if not spark.catalog.tableExists(AUDIT_TABLE):
        raise ValueError(
            f"Audit table '{AUDIT_TABLE}' does not exist. "
            "NB007 expects the existing Bronze audit table."
        )

    # Verify column compatibility.
    existing_columns = set(
        spark.table(AUDIT_TABLE).columns
    )

    expected_columns = set(
        audit_df.columns
    )

    if existing_columns != expected_columns:
        raise ValueError(
            "Existing audit table schema does not match "
            "the expected Bronze audit schema."
        )

    # Upsert by ingestion ID.
    delta_table = DeltaTable.forName(
        spark,
        AUDIT_TABLE
    )

    (
        delta_table.alias("target")
        .merge(
            audit_df.alias("source"),
            "target.ingestion_id = source.ingestion_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("=" * 60)
    print("Ingestion audit recorded successfully")
    print("=" * 60)

    print("Ingestion ID:", INGESTION_ID)
    print("Notebook:", NOTEBOOK_NAME)
    print("Dataset:", DATASET_NAME)
    print("Status:", status)
    print("Source records:", source_row_count)
    print("Records ingested:", target_row_count)

    if error_message:
        print("Error:", error_message)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Define helper functions

# CELL ********************

def normalise_column_name(column_name):
    name = str(column_name).strip().lower()

    name = re.sub(
        r"[^a-z0-9]+",
        "_",
        name
    )

    return name.strip("_")


def identify_code_column(
    columns,
    geography_type,
    preferred_year=None
):
    """
    Recognises columns such as:
    lsoa21cd
    lsoa21
    msoa21cd
    msoa21
    lad21cd
    lad23cd

    Does not select geography name columns.
    """

    pattern = re.compile(
        rf"^{geography_type}(\d{{2}})(cd)?$"
    )

    matches = []

    for column in columns:
        match = pattern.fullmatch(column)

        if match:
            year = match.group(1)
            matches.append((column, year))

    if not matches:
        raise ValueError(
            f"No {geography_type.upper()} code column found. "
            f"Available columns: {list(columns)}"
        )

    if preferred_year:
        preferred = [
            column
            for column, year in matches
            if year == preferred_year
        ]

        if len(preferred) == 1:
            return preferred[0]

    if len(matches) == 1:
        return matches[0][0]

    raise ValueError(
        f"Multiple {geography_type.upper()} code columns "
        f"found: {[m[0] for m in matches]}. "
        "Specify the intended geography version."
    )


def validate_geography_codes(
    dataframe,
    column_name,
    prefix
):
    values = dataframe[column_name].astype(str).str.strip()

    # ONS area codes are generally nine characters.
    pattern = rf"^[EW][0-9]{{8}}$"

    invalid = (
        values.eq("") |
        ~values.str.match(pattern)
    )

    invalid_count = int(invalid.sum())

    if invalid_count > 0:
        examples = (
            values[invalid]
            .head(5)
            .tolist()
        )

        raise ValueError(
            f"Invalid {prefix} codes in {column_name}. "
            f"Count: {invalid_count}. "
            f"Examples: {examples}"
        )

    print(
        f"{prefix} code validation passed: "
        f"{column_name}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Downloaded file validation and source profiling
# 


# CELL ********************

def load_and_profile_source():

    global geography_df
    global source_row_count
    global source_hash

    if not os.path.isfile(GEOGRAPHY_FILE_PATH):
        raise FileNotFoundError(
            f"File not found: {GEOGRAPHY_FILE_PATH}"
        )

    with open(GEOGRAPHY_FILE_PATH, "rb") as file:
        source_bytes = file.read()

    source_hash = hashlib.sha256(
        source_bytes
    ).hexdigest()

    geography_df = pd.read_csv(
        GEOGRAPHY_FILE_PATH,
        dtype=str,
        keep_default_na=False,
        encoding="utf-8-sig"
    )

    source_row_count = len(geography_df)

    if geography_df.empty:
        raise ValueError(
            "Geography source file is empty."
        )

    print("Source rows:", source_row_count)
    print("Source columns:", len(geography_df.columns))
    print("SHA256:", source_hash)

    print("\nOriginal columns:")
    print(geography_df.columns.tolist())

    print("\nSource data types:")
    print(geography_df.dtypes)

    print("\nDuplicate source rows:")
    print(geography_df.duplicated().sum())

    missing_counts = (
        geography_df
        .replace(r"^\s*$", np.nan, regex=True)
        .isna()
        .sum()
    )

    display(
        missing_counts.reset_index().rename(
            columns={
                "index": "column_name",
                0: "missing_count"
            }
        )
    )

    display(geography_df.head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Standardize Column Names
# 


# CELL ********************

def normalise_source_columns():

    global geography_df

    original_columns = geography_df.columns.tolist()

    normalised_columns = [
        normalise_column_name(column)
        for column in original_columns
    ]

    if any(not column for column in normalised_columns):
        raise ValueError(
            "Source contains an invalid empty column name."
        )

    if len(normalised_columns) != len(
        set(normalised_columns)
    ):
        raise ValueError(
            "Duplicate column names after normalisation."
        )

    geography_df.columns = normalised_columns

    print("Normalised columns:")
    print(geography_df.columns.tolist())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Geography Identifiers
# 
# ONS geography lookup files have different schemas depending on the geographical levels and reference year.

# CELL ********************

def validate_geography_identifiers():

    global LSOA_COLUMN
    global MSOA_COLUMN
    global LAD_COLUMN

    columns = geography_df.columns.tolist()

    LSOA_COLUMN = identify_code_column(
        columns,
        geography_type="lsoa",
        preferred_year="21"
    )

    MSOA_COLUMN = identify_code_column(
        columns,
        geography_type="msoa",
        preferred_year="21"
    )

    LAD_COLUMN = identify_code_column(
        columns,
        geography_type="lad",
        preferred_year="21"
    )

    print("Identified geography columns:")
    print("LSOA:", LSOA_COLUMN)
    print("MSOA:", MSOA_COLUMN)
    print("LAD :", LAD_COLUMN)

    validate_geography_codes(
        geography_df,
        LSOA_COLUMN,
        "LSOA"
    )

    validate_geography_codes(
        geography_df,
        MSOA_COLUMN,
        "MSOA"
    )

    validate_geography_codes(
        geography_df,
        LAD_COLUMN,
        "LAD"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Geographical Relationships


# CELL ********************

def validate_geography_relationships():

    relationships = (
        geography_df[
            [
                LSOA_COLUMN,
                MSOA_COLUMN,
                LAD_COLUMN
            ]
        ]
        .drop_duplicates()
    )

    relationship_counts = (
        relationships
        .groupby(LSOA_COLUMN)
        .agg({
            MSOA_COLUMN: "nunique",
            LAD_COLUMN: "nunique"
        })
    )

    invalid = relationship_counts[
        (relationship_counts[MSOA_COLUMN] > 1) |
        (relationship_counts[LAD_COLUMN] > 1)
    ]

    if not invalid.empty:
        display(invalid.head(20))

        raise ValueError(
            f"Found {len(invalid)} LSOAs with "
            "conflicting MSOA or LAD relationships."
        )

    print("Geography relationships validated.")

    print(
        "Distinct LSOAs:",
        geography_df[LSOA_COLUMN].nunique()
    )

    print(
        "Distinct MSOAs:",
        geography_df[MSOA_COLUMN].nunique()
    )

    print(
        "Distinct LADs:",
        geography_df[LAD_COLUMN].nunique()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Add Ingestion Metadata

# CELL ********************

def prepare_spark_dataframe():

    global geography_df
    global spark_df

    geography_df["_ingestion_id"] = INGESTION_ID

    geography_df["_ingestion_timestamp"] = (
        INGESTION_TIMESTAMP.isoformat()
    )

    geography_df["_source_system"] = SOURCE_SYSTEM

    geography_df["_source_file"] = os.path.basename(
        GEOGRAPHY_FILE_PATH
    )

    geography_df["_source_path"] = GEOGRAPHY_FILE_PATH

    geography_df["_source_sha256"] = source_hash

    schema = StructType([
        StructField(
            column,
            StringType(),
            True
        )
        for column in geography_df.columns
    ])

    spark_df = spark.createDataFrame(
        geography_df,
        schema=schema
    )

    spark_df = spark_df.withColumn(
        "_ingestion_timestamp",
        F.to_timestamp("_ingestion_timestamp")
    )

    print("Spark DataFrame created.")

    spark_df.printSchema()

    display(spark_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write to Bronze

# CELL ********************

def write_and_verify_bronze():

    global target_row_count

    # Check for an existing snapshot with this ingestion ID.
    if spark.catalog.tableExists(TARGET_TABLE):

        existing_count = (
            spark.table(TARGET_TABLE)
            .filter(
                F.col("_ingestion_id") == INGESTION_ID
            )
            .count()
        )

        if existing_count > 0:
            raise ValueError(
                f"Ingestion ID {INGESTION_ID} "
                "already exists in the target table."
            )

    (
        spark_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(TARGET_TABLE)
    )

    target_row_count = (
        spark.table(TARGET_TABLE)
        .filter(
            F.col("_ingestion_id") == INGESTION_ID
        )
        .count()
    )

    if target_row_count != source_row_count:
        raise ValueError(
            "Row count mismatch. "
            f"Source={source_row_count}, "
            f"Target={target_row_count}"
        )

    print("Bronze ingestion successful.")
    print("Rows written:", target_row_count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Record Ingestion Outcome

# CELL ********************

# ============================================================
# Execute NB007 ingestion
# ============================================================

try:

    ingestion_status = "RUNNING"

    print("Starting geography ingestion...")

    # Step 1: Read and profile
    load_and_profile_source()

    # Step 2: Normalise columns
    normalise_source_columns()

    # Step 3: Validate identifiers
    validate_geography_identifiers()

    # Step 4: Validate relationships
    validate_geography_relationships()

    # Step 5: Prepare Spark DataFrame
    prepare_spark_dataframe()

    # Step 6: Write and verify Bronze
    write_and_verify_bronze()

    ingestion_status = "SUCCESS"
    ingestion_error = None

except Exception as e:

    ingestion_status = "FAILED"

    ingestion_error = str(e)

    print("Ingestion failed:")
    print(traceback.format_exc())

finally:

    # Record the final outcome even if ingestion fails.
    record_ingestion_outcome(
        status=ingestion_status,
        error_message=ingestion_error
    )

    print("Final status:", ingestion_status)

if ingestion_status != "SUCCESS":
    raise RuntimeError(
        f"{NOTEBOOK_NAME} failed: {ingestion_error}"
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
