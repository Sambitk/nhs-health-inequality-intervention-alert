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

# # NB004 | Bronze Ingestion: ONS Population Estimates
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Source:** Office for National Statistics  
# **Dataset:** Population Estimates  
# **Notebook:** `NB004_Ingest_ONS_Population`
# 
# ## Purpose
# 
# This notebook ingests official population estimates into Microsoft Fabric.
# 
# Population estimates provide the denominators required to calculate population-based rates and compare health outcomes across geographical areas.
# 
# They also support population trend analysis and forecasting.
# 
# ## Source Data and Documentation
# 
# | Resource | Link |
# |---|---|
# | ONS population estimates | [Population estimates for England and Wales](https://www.ons.gov.uk/peoplepopulationandcommunity/populationandmigration/populationestimates/datasets/estimatesofthepopulationforenglandandwales) |
# | Population estimates time series | [ONS Population Estimates Time Series](https://www.ons.gov.uk/peoplepopulationandcommunity/populationandmigration/populationestimates/datasets/populationestimatestimeseriesdataset) |
# | ONS API | [ONS Developer Hub](https://developer.ons.gov.uk/) |
# 
# ## Input Data
# 
# The notebook uses configured ONS population data.
# 
# Depending on the source publication, data may include:
# 
# - Geography code.
# - Population estimate.
# - Reference year.
# - Age.
# - Sex.
# - Geographic level.
# 
# The actual source structure must be verified against the configured dataset.
# 
# ## Processing Responsibilities
# 
# 1. Retrieve or read the configured population dataset.
# 2. Validate source availability.
# 3. Inspect source columns.
# 4. Profile population values and datatypes.
# 5. Validate geography identifiers.
# 6. Preserve reference years.
# 7. Add ingestion metadata.
# 8. Write source records into Bronze.
# 9. Record ingestion outcomes.
# 
# ## Output
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Expected content:** Population estimates with their original geographic and temporal dimensions.
# 
# ## Downstream Usage
# 
# Population estimates support:
# 
# - Population-based health rates.
# - Demographic analysis.
# - Health inequality comparisons.
# - Population forecasting.
# - Population-weighted analytical measures.
# 
# ## Important Considerations
# 
# - Mid-year population estimates generally refer to 30 June.
# - Population estimates may be revised.
# - Geography boundaries may change.
# - Age and sex categories must be preserved.
# - Census counts and annual population estimates are not interchangeable.
# - Denominators must match the numerator's geography, population definition and reporting period.
# 
# **Design principle:** Preserve official population estimates and their statistical reference periods.


# MARKDOWN ********************

# ## Import Libraries

# CELL ********************

import io
import re
import uuid
import requests
import pandas as pd

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Configure Ingestion Parameters

# CELL ********************

# Dataset configuration
DATASET_ID = "TS001"
DATASET_VERSION = "3"
REFERENCE_YEAR = 2021

SOURCE_URL = (
    "https://static.ons.gov.uk/datasets/"
    "TS001-2021-3.csv"
)

SOURCE_NAME = "ONS_CENSUS_2021"

# Bronze destination
TARGET_TABLE = "ons_population_raw"

# Unique ingestion execution
INGESTION_ID = str(uuid.uuid4())

INGESTION_TIMESTAMP = datetime.now(timezone.utc)

print("Dataset:", DATASET_ID)
print("Reference year:", REFERENCE_YEAR)
print("Source:", SOURCE_URL)
print("Ingestion ID:", INGESTION_ID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Download ONS population data

# CELL ********************

headers = {
    "User-Agent": "NHS-Population-Health-Analytics/1.0",
    "Accept": "text/csv"
}

response = requests.get(
    SOURCE_URL,
    headers=headers,
    timeout=120
)

response.raise_for_status()

content_type = response.headers.get(
    "Content-Type", ""
).lower()

if "html" in content_type:
    raise ValueError(
        "Expected CSV but received HTML"
    )

raw_csv = response.content.decode("utf-8-sig")

if not raw_csv.strip():
    raise ValueError("Downloaded CSV is empty")

population_df = pd.read_csv(
    io.StringIO(raw_csv),
    dtype=str
)

print("Downloaded rows:", len(population_df))

display(population_df.head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Inspect the Source Data

# CELL ********************

print("Dataset shape:")
print(population_df.shape)

print("\nColumn names:")
print(population_df.columns.tolist())

print("\nData types:")
print(population_df.dtypes)

print("\nMissing values:")
print(population_df.isna().sum())

print("\nSample records:")
display(population_df.head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Source Schema

# CELL ********************

required_columns = [
    "Lower Tier Local Authorities Code",
    "Lower Tier Local Authorities",
    "Residence type (2 categories) Code",
    "Residence type (2 categories)",
    "Observation"
]

missing_columns = [
    col for col in required_columns
    if col not in population_df.columns
]

if missing_columns:
    raise ValueError(
        f"Missing required columns: {missing_columns}"
    )

if population_df.empty:
    raise ValueError("Source dataset contains no records")

print("Source schema validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Standardize Column Names

# CELL ********************

def normalise_column_name(column_name):
    column_name = column_name.strip().lower()

    column_name = re.sub(
        r"[^a-zA-Z0-9]+",
        "_",
        column_name
    )

    return column_name.strip("_")


population_df.columns = [
    normalise_column_name(col)
    for col in population_df.columns
]

display(population_df.head())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Rename Columns to consistent source-oriented names

# CELL ********************

population_df = population_df.rename(
    columns={
        "lower_tier_local_authorities_code":
            "geography_code",

        "lower_tier_local_authorities":
            "geography_name",

        "residence_type_2_categories_code":
            "residence_type_code",

        "residence_type_2_categories":
            "residence_type",

        "observation":
            "population_count"
    }
)

print(population_df.columns.tolist())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate population values

# CELL ********************

# Validate population counts before conversion
population_numeric = pd.to_numeric(
    population_df["population_count"],
    errors="coerce"
)

invalid_population = population_df[
    population_numeric.isna()
    | (population_numeric < 0)
    | (population_numeric % 1 != 0)
]

if not invalid_population.empty:
    display(invalid_population.head(20))

    raise ValueError(
        f"Found {len(invalid_population)} "
        "invalid population records"
    )

population_df["population_count"] = (
    population_numeric.astype("int64")
)

# Validate geography identifiers
invalid_geography = population_df[
    population_df["geography_code"].isna()
    | (
        population_df["geography_code"]
        .str.strip() == ""
    )
]

if not invalid_geography.empty:
    raise ValueError(
        "Found records without geography codes"
    )

print("Population validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Uniqueness

# CELL ********************

business_keys = [
    "geography_code",
    "residence_type_code"
]

duplicates = population_df[
    population_df.duplicated(
        subset=business_keys,
        keep=False
    )
]

if not duplicates.empty:
    display(duplicates)

    raise ValueError(
        "Duplicate geography and residence type "
        "combinations detected"
    )

print("Duplicate validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Add Ingestion metadata

# CELL ********************

population_df["dataset_id"] = DATASET_ID

population_df["dataset_version"] = DATASET_VERSION

population_df["reference_year"] = REFERENCE_YEAR

population_df["source_name"] = SOURCE_NAME

population_df["source_url"] = SOURCE_URL

population_df["ingestion_id"] = INGESTION_ID

population_df["ingestion_timestamp"] = (
    INGESTION_TIMESTAMP
)

display(population_df.head())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Define Explicit Spark Schema

# CELL ********************

population_schema = StructType([
    StructField(
        "geography_code",
        StringType(),
        False
    ),
    StructField(
        "geography_name",
        StringType(),
        True
    ),
    StructField(
        "residence_type_code",
        StringType(),
        False
    ),
    StructField(
        "residence_type",
        StringType(),
        True
    ),
    StructField(
        "population_count",
        LongType(),
        False
    ),
    StructField(
        "dataset_id",
        StringType(),
        False
    ),
    StructField(
        "dataset_version",
        StringType(),
        False
    ),
    StructField(
        "reference_year",
        LongType(),
        False
    ),
    StructField(
        "source_name",
        StringType(),
        False
    ),
    StructField(
        "source_url",
        StringType(),
        False
    ),
    StructField(
        "ingestion_id",
        StringType(),
        False
    ),
    StructField(
        "ingestion_timestamp",
        TimestampType(),
        False
    )
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Convert Pandas to Spark DataFrame

# CELL ********************

# Section 11: Convert Pandas to Spark DataFrame

schema_columns = [
    field.name
    for field in population_schema.fields
]

population_df = population_df[schema_columns].copy()

# Identify timestamp column position
timestamp_index = schema_columns.index(
    "ingestion_timestamp"
)

records = []

for row in population_df.itertuples(
    index=False,
    name=None
):
    row = list(row)

    # Convert Pandas Timestamp to Python datetime
    if isinstance(row[timestamp_index], pd.Timestamp):
        row[timestamp_index] = (
            row[timestamp_index].to_pydatetime()
        )

    records.append(tuple(row))

# Create Spark DataFrame
spark_df = spark.createDataFrame(
    records,
    schema=population_schema
)

spark_df.printSchema()

display(spark_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Spark Dataframe

# CELL ********************

source_count = len(population_df)

spark_count = spark_df.count()

if source_count != spark_count:
    raise ValueError(
        f"Row count mismatch: "
        f"Pandas={source_count}, "
        f"Spark={spark_count}"
    )

null_population_count = spark_df.filter(
    F.col("population_count").isNull()
).count()

if null_population_count > 0:
    raise ValueError(
        "Null population counts detected"
    )

print("Source records:", source_count)
print("Spark records:", spark_count)
print("Spark validation successful")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write to Bronze Lakehouse

# CELL ********************

# Ensure Lakehouse_Bronze is attached as default

table_exists = spark.catalog.tableExists(
    TARGET_TABLE
)

if table_exists:
    existing_count = (
        spark.table(TARGET_TABLE)
        .filter(
            (F.col("dataset_id") == DATASET_ID)
            & (
                F.col("dataset_version")
                == DATASET_VERSION
            )
            & (
                F.col("reference_year")
                == REFERENCE_YEAR
            )
        )
        .count()
    )

    if existing_count > 0:
        raise ValueError(
            "This dataset version has already "
            "been ingested. Skipping append."
        )

(
    spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(TARGET_TABLE)
)

print(
    f"Successfully ingested {spark_count} "
    f"records into {TARGET_TABLE}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate Bronze table

# CELL ********************

bronze_df = spark.table(TARGET_TABLE)

print("Total Bronze records:")
print(bronze_df.count())

print("Records for current ingestion:")

current_ingestion_df = bronze_df.filter(
    F.col("ingestion_id") == INGESTION_ID
)

print(current_ingestion_df.count())

display(
    current_ingestion_df.limit(20)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Check population distribution

# CELL ********************

display(
    spark_df.groupBy(
        "residence_type"
    )
    .agg(
        F.count("*").alias("record_count"),
        F.sum("population_count").alias(
            "total_population"
        ),
        F.min("population_count").alias(
            "minimum_population"
        ),
        F.max("population_count").alias(
            "maximum_population"
        )
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Record Ingestion outcome

# CELL ********************

audit_schema = StructType([
    StructField("ingestion_id", StringType(), False),
    StructField("notebook_name", StringType(), False),
    StructField("dataset_id", StringType(), False),
    StructField("source_name", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("record_count", LongType(), False),
    StructField("status", StringType(), False),
    StructField("ingestion_timestamp", TimestampType(), False)
])

audit_records = [(
    INGESTION_ID,
    "NB004_Ingest_ONS_Population",
    DATASET_ID,
    SOURCE_NAME,
    TARGET_TABLE,
    spark_count,
    "SUCCESS",
    INGESTION_TIMESTAMP
)]

audit_df = spark.createDataFrame(
    audit_records,
    schema=audit_schema
)

(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("ingestion_audit")
)

print("Ingestion audit recorded successfully")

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
