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

# # NB101 | Bronze Data Validation
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Notebook:** `NB101_Validate_Bronze`  
# **Source:** `Lakehouse_Bronze`  
# **Operation:** Data Quality Validation  
# **Execution:** After Bronze ingestion
# 
# ## Purpose
# 
# This notebook validates the integrity, completeness and traceability of datasets ingested into the Bronze layer of Microsoft Fabric.
# 
# Bronze represents the source-aligned foundation of the Population Health Intelligence Platform. Its primary responsibility is to preserve the original source data while maintaining sufficient metadata to support reproducibility, auditing and downstream processing.
# 
# The notebook establishes whether ingestion has completed successfully and whether the resulting datasets are suitable for further processing.
# 
# **The objective is to identify data quality issues, not to modify or cleanse Bronze records.**
# 
# ## Input Datasets
# 
# The notebook validates the outputs of the following ingestion notebooks:
# 
# | Notebook | Dataset |
# |---|---|
# | NB001_Ingest_Fingertips | OHID public-health indicators |
# | NB002_Ingest_Census | ONS Census 2021 |
# | NB003_Ingest_IMD | Index of Multiple Deprivation |
# | NB004_Ingest_ONS_Population | ONS population estimates |
# | NB005_Ingest_QOF | Quality and Outcomes Framework |
# | NB006_Ingest_Workforce | NHS workforce statistics |
# | NB007_Ingest_Geography | ONS geography lookup |
# 
# ### Input Configuration
# 
# **Lakehouse:** `Lakehouse_Bronze`
# 
# **Audit table:** `ingestion_audit`
# 
# The notebook should discover or use configured Bronze Delta tables rather than assuming every dataset follows the same schema.
# 
# ## Validation Responsibilities
# 
# ### 1. Dataset Availability
# 
# Verify that:
# 
# - Required Bronze tables exist.
# - Tables are accessible.
# - Delta tables can be read.
# - Expected ingestion snapshots are available.
# 
# ### 2. Record Count Validation
# 
# For each dataset:
# 
# - Calculate the ingested record count.
# - Compare counts against ingestion audit records.
# - Identify missing or incomplete ingestion snapshots.
# - Report unexpected record-count discrepancies.
# 
# ### 3. Schema Validation
# 
# Validate:
# 
# - Required columns.
# - Column datatypes.
# - Unexpected schema changes.
# - Duplicate column names.
# - Compatibility with established source contracts.
# 
# Source-specific schema expectations must be maintained separately.
# 
# ### 4. Null and Missing Value Profiling
# 
# Identify:
# 
# - Null values.
# - Blank strings.
# - Missing identifiers.
# - Missing reporting periods.
# - Missing mandatory metadata.
# 
# Not every null value represents a data quality failure.
# 
# Missing values must be evaluated against the source dataset's semantics.
# 
# ### 5. Duplicate Record Analysis
# 
# Identify:
# 
# - Exact duplicate records.
# - Duplicate business identifiers.
# - Repeated ingestion snapshots.
# - Unexpected duplication.
# 
# Valid source duplicates must not automatically be removed or classified as errors.
# 
# ### 6. Ingestion Audit Validation
# 
# Validate the existing `ingestion_audit` table.
# 
# Checks should include:
# 
# - Ingestion identifier.
# - Notebook name.
# - Dataset identifier.
# - Source name.
# - Target table.
# - Record count.
# - Ingestion status.
# - Records ingested.
# - Ingestion timestamp.
# - Reporting period.
# - Source file hash.
# - Source URL.
# 
# Ensure that audit records correspond to actual ingestion snapshots.
# 
# ### 7. Geography Identifier Profiling
# 
# Where applicable, validate the format and completeness of:
# 
# - LSOA codes.
# - MSOA codes.
# - Local authority codes.
# - Other published geography identifiers.
# 
# Preserve the geographical reference year.
# 
# ### 8. Source Fidelity
# 
# Confirm that Bronze processing has not unintentionally:
# 
# - Removed source records.
# - Aggregated source values.
# - Changed geographical identifiers.
# - Applied business transformations.
# - Replaced meaningful missing values.
# - Modified published indicator values.
# 
# ## Expected Outputs
# 
# The notebook should produce:
# 
# 1. Dataset-level validation results.
# 2. Schema validation results.
# 3. Record-count reconciliation.
# 4. Null and duplicate profiling.
# 5. Audit completeness results.
# 6. Validation failures and warnings.
# 7. Overall Bronze validation status.
# 
# Validation results should be persisted in an approved operational data quality structure without modifying the original Bronze datasets.
# 
# ## Downstream Dependencies
# 
# Successful Bronze validation provides the quality checkpoint for Silver transformations.
# 
# Typical downstream processing includes:
# 
# - NB201_Transform_Geography
# - NB202_Transform_Demographics
# - NB203_Transform_Deprivation
# - NB204_Transform_Health_Indicators
# - NB205_Transform_QOF
# - NB206_Transform_Workforce
# 
# ## Important Considerations
# 
# - Bronze data must remain source-aligned.
# - Validation must not silently modify source records.
# - Source-specific quality rules are required.
# - Null values may be valid.
# - Duplicate rows may be legitimate.
# - Historical ingestion snapshots must be distinguished.
# - Failed validation must be visible to orchestration.
# 
# **Design principle:** Validate source integrity and ingestion completeness without changing the original data.


# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
