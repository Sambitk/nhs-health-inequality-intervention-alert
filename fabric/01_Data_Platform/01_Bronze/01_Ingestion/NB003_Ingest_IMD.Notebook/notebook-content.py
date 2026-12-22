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

# # NB003 | Bronze Ingestion: Index of Multiple Deprivation
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Source:** UK Government  
# **Dataset:** English Indices of Deprivation  
# **Notebook:** `NB003_Ingest_IMD`
# 
# ## Purpose
# 
# This notebook ingests the English Index of Multiple Deprivation (IMD) dataset into Microsoft Fabric.
# 
# IMD measures relative deprivation across small geographical areas in England.
# 
# The dataset provides an important socioeconomic dimension for analysing inequalities in health outcomes, healthcare access and population vulnerability.
# 
# ## Source Data and Documentation
# 
# | Resource | Link |
# |---|---|
# | IMD collection | [English Indices of Deprivation](https://www.gov.uk/government/collections/english-indices-of-deprivation) |
# | IMD 2019 | [English Indices of Deprivation 2019](https://www.gov.uk/government/statistics/english-indices-of-deprivation-2019) |
# 
# ## Input Data
# 
# The notebook ingests the configured IMD release.
# 
# Typical fields include:
# 
# - LSOA identifier.
# - IMD rank.
# - IMD decile.
# - Deprivation scores, where included.
# - Deprivation domain measures, where included.
# 
# The exact fields depend on the selected release and source file.
# 
# ## Processing Responsibilities
# 
# 1. Read the configured IMD source file.
# 2. Validate source availability.
# 3. Inspect source column names and datatypes.
# 4. Validate required deprivation fields.
# 5. Preserve LSOA identifiers.
# 6. Profile missing or invalid values.
# 7. Apply technical datatype conversions.
# 8. Add ingestion metadata.
# 9. Write the data to Bronze.
# 10. Record ingestion outcomes.
# 
# ## Output
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Expected content:** Source deprivation measures indexed by LSOA.
# 
# ## Downstream Usage
# 
# IMD data supports:
# 
# - Deprivation-based population segmentation.
# - Health inequality comparisons.
# - Identification of highly deprived communities.
# - Socioeconomic risk modelling.
# - Intervention prioritisation.
# 
# ## Important Considerations
# 
# - IMD measures relative deprivation.
# - A rank is not an absolute measure of deprivation.
# - IMD decile 1 represents the most deprived 10% of areas.
# - Different IMD releases may use different geographic boundaries.
# - The source release year must be preserved.
# - Do not compare ranks across releases as though they measure absolute change.
# 
# **Design principle:** Preserve deprivation measures and their source reference year before geographic harmonisation.


# CELL ********************

import requests
import pandas as pd
import re
import hashlib
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

DATASET_NAME = "IMD_2025"
SOURCE_NAME = "MHCLG"
SOURCE_YEAR = 2025

SOURCE_URL = (
    "https://open-data.communities.gov.uk/datasets/"
    "indices-of-deprivation-2025/csvw/"
    "2025_all_iod_scores_ranks_deciles.csv"
)

TARGET_TABLE = "imd_raw"

INGESTION_TIMESTAMP = datetime.now(timezone.utc)

print(f"Dataset: {DATASET_NAME}")
print(f"Source: {SOURCE_NAME}")
print(f"Target: {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Download Source Data

# CELL ********************

response = requests.get(
    SOURCE_URL,
    headers={
        "User-Agent": "Mozilla/5.0",
        "Accept": "text/csv"
    },
    timeout=120
)

response.raise_for_status()

content_type = response.headers.get("Content-Type", "")

if "csv" not in content_type.lower() and "text/plain" not in content_type.lower():
    raise ValueError(
        f"Unexpected content type: {content_type}"
    )

csv_bytes = response.content

if not csv_bytes:
    raise ValueError("Downloaded file is empty")

source_hash = hashlib.sha256(csv_bytes).hexdigest()

print("Download successful")
print(f"Size: {len(csv_bytes):,} bytes")
print(f"SHA256: {source_hash}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Load into Pandas dataframe

# CELL ********************

from io import BytesIO

imd_df = pd.read_csv(
    BytesIO(csv_bytes),
    dtype=str,
    keep_default_na=False
)

print(f"Rows: {len(imd_df):,}")
print(f"Columns: {len(imd_df.columns)}")

display(imd_df.head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Inspect Source Schema

# CELL ********************

print("Source columns:")

for index, column in enumerate(imd_df.columns, start=1):
    print(f"{index:03d}: {column}")

print("\nData types:")
print(imd_df.dtypes)

print("\nMissing values:")
display(
    imd_df.replace("", pd.NA)
          .isna()
          .sum()
          .sort_values(ascending=False)
          .to_frame("missing_count")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Standardize Column Names

# CELL ********************

def normalise_column_name(column):
    column = column.strip().lower()
    column = re.sub(r"[^a-z0-9_]", "_", column)
    column = re.sub(r"_+", "_", column)
    return column.strip("_")


original_columns = imd_df.columns.tolist()

normalised_columns = [
    normalise_column_name(column)
    for column in original_columns
]

if len(normalised_columns) != len(set(normalised_columns)):
    raise ValueError(
        "Column name collision after normalisation"
    )

column_mapping = dict(
    zip(original_columns, normalised_columns)
)

imd_df.rename(
    columns=column_mapping,
    inplace=True
)

display(pd.DataFrame(
    column_mapping.items(),
    columns=["source_column", "normalised_column"]
))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Validate Source Data

# CELL ********************

required_columns = [
    "lsoa_code",
    "index_of_multiple_deprivation_rank",
    "index_of_multiple_deprivation_decile"
]

# Check required columns
missing_columns = [
    column
    for column in required_columns
    if column not in imd_df.columns
]

if missing_columns:
    raise ValueError(
        f"Missing required columns: {missing_columns}"
    )

# Check missing LSOA codes
missing_lsoa = (
    imd_df["lsoa_code"]
    .str.strip()
    .eq("")
    .sum()
)

# Check duplicate LSOA codes
duplicate_lsoa = (
    imd_df["lsoa_code"]
    .duplicated()
    .sum()
)

# Validate IMD deciles (1-10)
imd_deciles = pd.to_numeric(
    imd_df["index_of_multiple_deprivation_decile"],
    errors="coerce"
)

invalid_deciles = (
    ~imd_deciles.between(1, 10)
).sum()

# Validate IMD ranks (positive integers)
imd_ranks = pd.to_numeric(
    imd_df["index_of_multiple_deprivation_rank"],
    errors="coerce"
)

invalid_ranks = (
    imd_ranks.isna()
    | (imd_ranks < 1)
    | (imd_ranks % 1 != 0)
).sum()

# Display validation results
print(f"Missing LSOA codes: {missing_lsoa}")
print(f"Duplicate LSOA codes: {duplicate_lsoa}")
print(f"Invalid IMD deciles: {invalid_deciles}")
print(f"Invalid IMD ranks: {invalid_ranks}")

# Fail ingestion if validation fails
if missing_lsoa > 0:
    raise ValueError("Missing LSOA codes detected")

if duplicate_lsoa > 0:
    raise ValueError("Duplicate LSOA codes detected")

if invalid_deciles > 0:
    raise ValueError("Invalid IMD deciles detected")

if invalid_ranks > 0:
    raise ValueError("Invalid IMD ranks detected")

print("Source validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Add Ingestion Metadata

# CELL ********************

imd_df["_source_system"] = SOURCE_NAME
imd_df["_dataset_name"] = DATASET_NAME
imd_df["_source_year"] = str(SOURCE_YEAR)
imd_df["_source_url"] = SOURCE_URL
imd_df["_source_sha256"] = source_hash
imd_df["_ingested_at_utc"] = (
    INGESTION_TIMESTAMP.isoformat()
)

print("Ingestion metadata added")

display(imd_df.head(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Convert to Spark DataFrame

# CELL ********************

schema = StructType([
    StructField(
        column,
        StringType(),
        True
    )
    for column in imd_df.columns
])

spark_df = spark.createDataFrame(
    imd_df.to_dict("records"),
    schema=schema
)

print("Spark DataFrame created")

spark_df.printSchema()

display(spark_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Validate Lakehouse attachment

# CELL ********************

print("Checking Spark database context")

current_database = spark.catalog.currentDatabase()

print(f"Current database: {current_database}")

spark.sql("SHOW TABLES").show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Write to Bronze Delta table

# CELL ********************

(
    spark_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

print(f"Successfully written: {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Validate Persisted Data

# CELL ********************

bronze_df = spark.table(TARGET_TABLE)

source_count = len(imd_df)
target_count = bronze_df.count()

print(f"Source records: {source_count:,}")
print(f"Target records: {target_count:,}")

if source_count != target_count:
    raise ValueError(
        "Source and target record counts do not match"
    )

print("Record count validation successful")

display(
    bronze_df.select(
        "lsoa_code",
        "index_of_multiple_deprivation_rank",
        "index_of_multiple_deprivation_decile",
        "_source_year",
        "_ingested_at_utc"
    ).limit(10)
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Check Deprivation Distribution

# CELL ********************

display(
    bronze_df
    .groupBy("index_of_multiple_deprivation_decile")
    .agg(
        F.count("*").alias("lsoa_count")
    )
    .orderBy(
        F.col("index_of_multiple_deprivation_decile").cast("int")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Ingestion Summary

# CELL ********************

ingestion_summary = {
    "dataset": DATASET_NAME,
    "source": SOURCE_NAME,
    "source_year": SOURCE_YEAR,
    "target_table": TARGET_TABLE,
    "source_records": source_count,
    "target_records": target_count,
    "source_sha256": source_hash,
    "ingestion_timestamp": INGESTION_TIMESTAMP.isoformat(),
    "status": "SUCCESS"
}

display(pd.DataFrame([ingestion_summary]))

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
