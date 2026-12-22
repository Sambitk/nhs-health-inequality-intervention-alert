# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # NB207 | Silver Data Validation
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Silver  
# **Notebook:** `NB207_Validate_Silver`  
# **Source:** `Lakehouse_Silver`  
# **Operation:** Transformation and Data Quality Validation  
# **Execution:** After Silver transformations
# 
# ## Purpose
# 
# This notebook validates the accuracy, consistency and integrity of datasets transformed into the Silver layer.
# 
# Silver contains standardised, validated and harmonised data derived from Bronze sources.
# 
# The purpose of this notebook is to verify that transformations have produced reliable datasets suitable for analytical modelling, feature engineering and downstream integration.
# 
# Unlike Bronze validation, Silver validation evaluates business rules and transformation correctness.
# 
# ## Input Datasets
# 
# The notebook validates outputs produced by the Silver transformation notebooks.
# 
# | Notebook | Transformation |
# |---|---|
# | NB201_Transform_Geography | Geography standardisation |
# | NB202_Transform_Demographics | Demographic standardisation |
# | NB203_Transform_Deprivation | Deprivation data transformation |
# | NB204_Transform_Health_Indicators | Public-health indicator transformation |
# | NB205_Transform_QOF | QOF transformation |
# | NB206_Transform_Workforce | Workforce transformation |
# 
# ### Input Configuration
# 
# **Primary Lakehouse:** `Lakehouse_Silver`
# 
# **Reference Lakehouse:** `Lakehouse_Bronze`
# 
# Silver table names and validation contracts must be derived from the actual implemented transformations.
# 
# ## Validation Responsibilities
# 
# ### 1. Schema Conformance
# 
# Verify:
# 
# - Required business columns.
# - Expected datatypes.
# - Standardised column names.
# - Consistent identifier formats.
# - Required metadata.
# - Compatibility with downstream data contracts.
# 
# ### 2. Data Completeness
# 
# Validate:
# 
# - Mandatory business attributes.
# - Geographic coverage.
# - Reporting-period coverage.
# - Population and indicator availability.
# - Missing values introduced during transformation.
# 
# Distinguish source-level missing values from transformation-generated missing values.
# 
# ### 3. Geography Harmonisation
# 
# Validate relationships between:
# 
# - Output Areas.
# - LSOAs.
# - MSOAs.
# - Local authorities.
# - NHS organisational geographies, where applicable.
# 
# Checks should include:
# 
# - Geographic identifier validity.
# - Reference-year consistency.
# - Missing lookup relationships.
# - Duplicate geographical mappings.
# - Unexpected one-to-many relationships.
# - Crosswalk coverage.
# 
# Different geographical vintages must not be treated as interchangeable without an explicit mapping.
# 
# ### 4. Transformation Accuracy
# 
# Verify that Silver transformations correctly implement:
# 
# - Datatype conversion.
# - Standardisation.
# - Source filtering.
# - Deduplication rules.
# - Derived attributes.
# - Business-level cleaning.
# - Geographic mapping.
# 
# Transformation rules should be tested against known source records.
# 
# ### 5. Referential Integrity
# 
# Validate relationships between standardised datasets.
# 
# Examples include:
# 
# - Health indicators to geography.
# - Deprivation measures to LSOA.
# - Population estimates to geography.
# - QOF records to organisational references.
# - Workforce observations to organisational references.
# 
# Identify unmatched records and unexpected relationships.
# 
# ### 6. Numeric and Statistical Validation
# 
# Validate:
# 
# - Non-negative population counts.
# - Valid percentage ranges.
# - Valid deprivation deciles.
# - Appropriate treatment of suppressed values.
# - Numeric conversion accuracy.
# - Consistency of rates and denominators.
# 
# Apply numeric constraints only where supported by the source definition.
# 
# ### 7. Reconciliation with Bronze
# 
# Compare Silver outputs with their corresponding Bronze sources.
# 
# Checks should include:
# 
# - Source record counts.
# - Transformation exclusions.
# - Duplicate removal.
# - Invalid record handling.
# - Aggregation or filtering effects.
# - Expected versus actual output counts.
# 
# Record-count differences must be explainable through documented transformation rules.
# 
# ### 8. Data Uniqueness
# 
# Validate expected business keys.
# 
# Examples:
# 
# - Geography code and reference year.
# - Indicator, geography and reporting period.
# - Organisation and reporting period.
# - Deprivation area and release year.
# 
# Uniqueness rules must reflect the actual dataset grain.
# 
# ### 9. Data Lineage
# 
# Verify that Silver records can be traced to their Bronze source.
# 
# Lineage should identify:
# 
# - Source dataset.
# - Source version.
# - Transformation notebook.
# - Processing timestamp.
# - Relevant ingestion identifiers.
# 
# ## Expected Outputs
# 
# The notebook should produce:
# 
# 1. Silver validation results.
# 2. Schema conformance results.
# 3. Geographic consistency results.
# 4. Referential integrity results.
# 5. Transformation reconciliation results.
# 6. Business-rule validation results.
# 7. Data quality warnings and failures.
# 8. Overall Silver validation status.
# 
# Validation results should be persisted in an approved operational quality structure.
# 
# ## Downstream Dependencies
# 
# Validated Silver datasets provide the foundation for:
# 
# - Gold dimensional modelling.
# - Population-health analytical marts.
# - Feature engineering.
# - Forecasting.
# - AI knowledge preparation.
# 
# ## Important Considerations
# 
# - Transformation correctness must be independently verified.
# - Geography reference years must remain explicit.
# - Unmatched geography records must be reported.
# - Source-to-target record differences require explanation.
# - Business keys must reflect dataset grain.
# - Validation must not silently repair incorrect transformations.
# - Failed validation should prevent publication of affected datasets where quality requirements are mandatory.
# 
# **Design principle:** Ensure that transformed data is standardised, internally consistent, traceable and suitable for analytical integration.


# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
