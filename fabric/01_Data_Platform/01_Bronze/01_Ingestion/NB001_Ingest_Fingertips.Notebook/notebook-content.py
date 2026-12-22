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

# # NB001 | Bronze Ingestion: OHID Fingertips
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Source:** Office for Health Improvement and Disparities (OHID)  
# **Dataset:** Fingertips Public Health Profiles  
# **Notebook:** `NB001_Ingest_Fingertips`
# 
# ## Purpose
# 
# This notebook ingests public-health indicators from the OHID Fingertips platform into the Microsoft Fabric Bronze Lakehouse.
# 
# Fingertips provides indicators covering population health, health outcomes, wider determinants of health and health inequalities.
# 
# The ingested data forms a foundation for identifying geographical variations, analysing trends and supporting evidence-based intervention planning.
# 
# ## Source Data and Documentation
# 
# | Resource | Link |
# |---|---|
# | Fingertips portal | *A potentially unsafe link has been removed* |
# | API documentation | *A potentially unsafe link has been removed* |
# | API guidance | [Fingertips API guidance](https://fingertips.phe.org.uk/profile/guidance/supporting-information/api) |
# | API user guide | [Fingertips API Guide (PDF)](https://fingertips.phe.org.uk/documents/fingertips_api_guide.pdf) |
# 
# ### Input Configuration
# 
# The notebook uses configured indicator identifiers to retrieve selected public-health data.
# 
# Important configuration includes:
# 
# - Indicator IDs
# - API endpoint
# - Request headers
# - Geographic coverage
# - Source reporting periods
# 
# Indicator definitions and available geographies should be checked before adding new indicators.
# 
# ## Processing Responsibilities
# 
# 1. Retrieve configured indicators from the Fingertips API.
# 2. Validate HTTP responses and source content.
# 3. Combine retrieved indicator records.
# 4. Profile source columns and datatypes.
# 5. Handle technical datatype compatibility.
# 6. Preserve indicator values and source metadata.
# 7. Add ingestion metadata.
# 8. Write the data into Bronze Delta storage.
# 9. Record ingestion outcomes.
# 
# ## Output
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Expected content:** Raw public-health indicator observations, including available geography, reporting period, indicator values and supporting metadata.
# 
# ## Downstream Usage
# 
# The dataset supports:
# 
# - Health inequality analysis.
# - Geographic comparisons.
# - Public-health trend analysis.
# - Health indicator modelling.
# - Population-health intelligence.
# 
# Business-level harmonisation and analytical transformations belong in the Silver layer.
# 
# ## Important Considerations
# 
# - Indicators have different reporting frequencies.
# - Geographic coverage varies between indicators.
# - Some observations may be suppressed or unavailable.
# - Confidence intervals and indicator definitions must be preserved.
# - Missing values must not automatically be interpreted as zero.
# 
# **Design principle:** Preserve source-level public-health evidence before applying analytical transformations.


# MARKDOWN ********************

# **Configuration**

# CELL ********************

# Parameters

WORKSPACE = "nhs-health-intelligence-dev"
LAKEHOUSE = "Lakehouse_Bronze"

BASE_URL = "https://fingertips.phe.org.uk/api"

INDICATOR_IDS = [
    90362, # Life Expectancy
    92443, # Smoking
    93088 # Obesity
]

LOAD_TYPE = "incremental"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Imports**

# CELL ********************

import requests
import uuid
import re
import pandas as pd
import numpy as np

from io import StringIO
from datetime import datetime

from pyspark.sql import functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Utility Functions**

# CELL ********************

def get_indicator_data(indicator_id: int) -> pd.DataFrame:

    print(f"Requesting indicator {indicator_id}")
    url = f"{BASE_URL}/all_data/csv/for_one_indicator"
    response = requests.get(
        url,
        params={
            "indicator_id": indicator_id
        },
        headers={
            "Accept": "text/csv",
            "User-Agent": "Mozilla/5.0"
        },
        timeout=60
    )
    response.raise_for_status()

    return pd.read_csv(StringIO(response.text))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Extract Data**

# CELL ********************


LOAD_ID = str(uuid.uuid4())
INGESTION_TS = datetime.utcnow()

dataframes = []

for indicator_id in INDICATOR_IDS:

    df = get_indicator_data(indicator_id)

    print(f"Retrieved {len(df)} rows for indicator {indicator_id}")

    df["load_id"] = LOAD_ID
    df["ingestion_timestamp"] = INGESTION_TS

    dataframes.append(df)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


dataframes[0].info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Create Raw Bronze Dataset**

# CELL ********************

import re

def normalize_column_name(column_name):
    # Convert to lowercase
    column_name = column_name.strip().lower()

    # Replace spaces and special characters with underscores
    column_name = re.sub(r"[^a-zA-Z0-9]+", "_", column_name)

    # Remove leading and trailing underscores
    return column_name.strip("_")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

combined_df = pd.concat(dataframes, ignore_index=True)
combined_df.columns = [normalize_column_name(col) for col in combined_df.columns]

print(combined_df.columns.tolist())
print(f"Total rows retrieved: {len(combined_df)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType
)

# Map Pandas dtypes to Spark types
type_mapping = {
    "object": StringType(),
    "int64": LongType(),
    "float64": DoubleType(),
    "datetime64[us]": TimestampType()
}

schema = StructType([
    StructField(
        col,
        type_mapping[str(dtype)],
        nullable=True
    )
    for col, dtype in combined_df.dtypes.items()
])
combined_df["time_period"] = (
    combined_df["time_period"].astype("string")
)
combined_df.info()
combined_df.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Convert to Spark**

# CELL ********************

spark_df = spark.createDataFrame(combined_df)
display(spark_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Basic Data quality Checks

record_count = spark_df.count()
print(f"rows loaded: {record_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Duplicate Check

duplicate_count = (spark_df
                .groupBy("indicator_id", "area_code", "time_period")
                .count()
                .filter(F.col("count") > 1)
                .count()
                )

print(f"Potential duplicates: {duplicate_count}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Null Area Codes

null_area_count = (
    spark_df
    .filter(
        F.col("area_code").isNull()
    )
    .count()
)

print(f"Null Area Codes: {null_area_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Write Bronze Table**

# CELL ********************

(spark_df.write.mode("overwrite").saveAsTable("fingertips_raw"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Write Audit Record**

# CELL ********************

audit_data = [
    (
        LOAD_ID,
        "FINGERTIPS",
        record_count,
        INGESTION_TS
    )
]

audit_df = spark.createDataFrame(
    audit_data,
    [
        "load_id",
        "source_system",
        "record_count",
        "ingestion_timestamp"
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Write Audit Table**

# CELL ********************

(
    audit_df.write
    .mode("append")
    .saveAsTable(
        "audit_ingestion"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Summary**

# CELL ********************

print("===================================")
print("Fingertips Ingestion Complete")
print("===================================")
print(f"Load ID      : {LOAD_ID}")
print(f"Rows Loaded  : {record_count:,}")
print(f"Indicators   : {len(INDICATOR_IDS)}")
print(f"Timestamp    : {INGESTION_TS}")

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
