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

# # NB102 | Bronze Source Data Profiling
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Bronze  
# **Notebook:** `NB102_Profile_Bronze`  
# **Source:** `Lakehouse_Bronze`  
# **Operation:** Data Profiling and Quality Assessment  
# **Execution:** After Bronze ingestion
# 
# ## Purpose
# 
# This notebook performs systematic profiling of datasets stored in the Bronze layer of Microsoft Fabric.
# 
# Its objective is to understand the structure, completeness, distribution and characteristics of ingested source data before Silver transformations are applied.
# 
# Unlike `NB101_Validate_Bronze`, which evaluates data against defined quality rules, this notebook generates descriptive statistics and profiling information to support data exploration, transformation design and quality monitoring.
# 
# The notebook must not modify source data.
# 
# ## Input Datasets
# 
# The notebook profiles Bronze outputs produced by:
# 
# | Notebook | Dataset |
# |---|---|
# | NB001_Ingest_Fingertips | OHID Fingertips |
# | NB002_Ingest_Census | ONS Census 2021 |
# | NB003_Ingest_IMD | Index of Multiple Deprivation |
# | NB004_Ingest_ONS_Population | ONS population estimates |
# | NB005_Ingest_QOF | Quality and Outcomes Framework |
# | NB006_Ingest_Workforce | NHS workforce statistics |
# | NB007_Ingest_Geography | ONS geography lookup |
# 
# ### Input Configuration
# 
# **Primary Lakehouse:** `Lakehouse_Bronze`
# 
# **Audit table:** `ingestion_audit`
# 
# The notebook should use a configurable dataset registry to identify tables, relevant columns, source versions and profiling requirements.
# 
# ## Processing Responsibilities
# 
# ### 1. Dataset Inventory
# 
# Collect:
# 
# - Table name.
# - Schema.
# - Record count.
# - Column count.
# - Latest ingestion timestamp.
# - Available ingestion snapshots.
# - Source identifiers.
# 
# ### 2. Column Profiling
# 
# For each column, calculate where applicable:
# 
# - Datatype.
# - Non-null count.
# - Null count.
# - Null percentage.
# - Distinct value count.
# - Blank-string count.
# - Minimum and maximum values.
# - Minimum and maximum string lengths.
# 
# ### 3. Numeric Profiling
# 
# For numeric columns, calculate:
# 
# - Minimum.
# - Maximum.
# - Mean.
# - Standard deviation.
# - Median.
# - Relevant percentiles.
# - Zero-value count.
# - Negative-value count.
# - Non-finite value count, where applicable.
# 
# Numeric profiling must exclude identifiers and categorical codes that happen to contain digits.
# 
# ### 4. Categorical Profiling
# 
# For categorical columns, calculate:
# 
# - Distinct values.
# - Most frequent values.
# - Frequency distribution.
# - Unexpected categories.
# - Blank and missing values.
# 
# High-cardinality columns should use controlled profiling limits.
# 
# ### 5. Duplicate Analysis
# 
# Identify:
# 
# - Exact duplicate rows.
# - Duplicate business keys, where defined.
# - Repeated ingestion snapshots.
# - Potentially unexpected record duplication.
# 
# Do not automatically classify legitimate source duplicates as errors.
# 
# ### 6. Temporal Profiling
# 
# Where reporting-period fields exist, identify:
# 
# - Earliest reporting period.
# - Latest reporting period.
# - Number of reporting periods.
# - Missing periods.
# - Record distribution by period.
# 
# ### 7. Geography Profiling
# 
# Where geography identifiers exist, calculate:
# 
# - Distinct geography codes.
# - Geography coverage.
# - Missing geography identifiers.
# - Identifier-format distributions.
# - Available geographic reference years.
# 
# ### 8. Profiling History
# 
# Support comparisons between profiling executions to identify:
# 
# - Schema changes.
# - Unexpected record-count changes.
# - Changes in null percentages.
# - New categorical values.
# - Changes in numeric distributions.
# 
# ## Expected Outputs
# 
# The notebook should produce:
# 
# 1. Dataset-level profiling summary.
# 2. Column-level profiling statistics.
# 3. Numeric distribution summaries.
# 4. Categorical frequency summaries.
# 5. Missing-value analysis.
# 6. Duplicate analysis.
# 7. Temporal coverage analysis.
# 8. Geography coverage analysis.
# 9. Profiling execution metadata.
# 
# Profiling results should be persisted in an approved operational profiling structure.
# 
# ## Downstream Usage
# 
# The outputs support:
# 
# - NB101_Validate_Bronze.
# - Silver transformation design.
# - Data quality rule development.
# - Schema evolution monitoring.
# - Operational data quality reporting.
# 
# ## Reference Documentation
# 
# - *A potentially unsafe link has been removed*
# - *A potentially unsafe link has been removed*
# - *A potentially unsafe link has been removed*
# 
# ## Important Considerations
# 
# - Profiling should be read-only against Bronze source tables.
# - Large datasets may require sampling or approximate statistics.
# - Sampling must be explicitly identified.
# - Null values are not automatically errors.
# - Numeric identifiers must not be treated as measures.
# - Source-specific statistical meanings must be preserved.
# - Historical snapshots should be profiled separately where appropriate.
# 
# **Design principle:** Understand and document source data characteristics before applying transformations or business rules.


# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
