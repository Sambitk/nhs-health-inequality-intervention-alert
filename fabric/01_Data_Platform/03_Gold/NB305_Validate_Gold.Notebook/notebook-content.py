# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # NB305 | Gold Data Validation
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Gold  
# **Notebook:** `NB305_Validate_Gold`  
# **Source:** `Lakehouse_Gold`  
# **Operation:** Analytical Model and Data Quality Validation  
# **Execution:** After Gold processing
# 
# ## Purpose
# 
# This notebook validates the correctness, completeness and analytical reliability of datasets produced in the Gold layer.
# 
# Gold contains curated, business-ready datasets designed for population-health analytics, reporting, forecasting and downstream AI applications.
# 
# The objective is to ensure that analytical models and measures are accurate, internally consistent and suitable for consumption.
# 
# ## Input Datasets
# 
# The notebook validates Gold outputs produced by the following planned notebooks:
# 
# | Notebook | Gold Output |
# |---|---|
# | NB301_Build_Geography_Dimension | Geography dimension |
# | NB302_Build_Population_Dimension | Population dimension |
# | NB303_Build_Health_Indicator_Facts | Health indicator facts |
# | NB304_Build_Health_Inequality_Mart | Health inequality analytical mart |
# 
# ### Input Configuration
# 
# **Primary Lakehouse:** `Lakehouse_Gold`
# 
# **Reference Lakehouse:** `Lakehouse_Silver`
# 
# Gold validation rules must align with the implemented dimensional models and approved analytical definitions.
# 
# ## Validation Responsibilities
# 
# ### 1. Analytical Schema Validation
# 
# Verify:
# 
# - Expected dimension tables.
# - Expected fact tables.
# - Required analytical attributes.
# - Business keys.
# - Surrogate keys, where implemented.
# - Relationships between dimensions and facts.
# - Schema compatibility with consuming applications.
# 
# ### 2. Dimensional Integrity
# 
# Validate:
# 
# - Dimension key uniqueness.
# - Missing dimension references.
# - Orphaned fact records.
# - Duplicate dimension members.
# - Unexpected relationship cardinality.
# - Historical dimension handling, where implemented.
# 
# ### 3. Fact Table Integrity
# 
# Verify that:
# 
# - Fact records have the expected grain.
# - Measures are not duplicated through joins.
# - Required dimensional references exist.
# - Aggregations follow approved definitions.
# - Fact counts reconcile with Silver inputs.
# 
# ### 4. Population and Rate Validation
# 
# Validate calculations involving:
# 
# - Population denominators.
# - Health indicator numerators.
# - Rates per population.
# - Percentages.
# - Geographic aggregations.
# - Time-period comparisons.
# 
# Ensure numerator and denominator definitions are compatible.
# 
# Do not combine incompatible geographical levels or reporting periods.
# 
# ### 5. Health Inequality Measures
# 
# Validate approved analytical measures, potentially including:
# 
# - Differences between geographical areas.
# - Deprivation-stratified comparisons.
# - Population-weighted measures.
# - Trends in health outcomes.
# - Relative and absolute inequality measures.
# 
# Each measure must have a documented calculation definition.
# 
# Do not introduce new analytical formulas without establishing their statistical meaning.
# 
# ### 6. Aggregation Accuracy
# 
# Verify that:
# 
# - Aggregations do not double-count populations.
# - Geographic rollups use valid relationships.
# - Measures are aggregated appropriately.
# - Percentages and rates are recalculated from suitable numerators and denominators where required.
# - Non-additive measures are not incorrectly summed.
# 
# ### 7. Reconciliation with Silver
# 
# Compare Gold outputs against their Silver sources.
# 
# Validate:
# 
# - Input coverage.
# - Transformation and aggregation rules.
# - Record-count changes.
# - Measure totals.
# - Excluded records.
# - Unmatched dimension references.
# 
# Differences must be explainable through documented Gold modelling rules.
# 
# ### 8. Reporting Readiness
# 
# Verify that datasets support intended reporting requirements.
# 
# Checks should include:
# 
# - Geographic coverage.
# - Reporting-period completeness.
# - Consistent measure definitions.
# - Valid comparison groups.
# - Availability of required dimensions.
# - Appropriate handling of missing and suppressed values.
# 
# ### 9. Downstream AI and Forecasting Readiness
# 
# Validate that published datasets provide:
# 
# - Stable analytical identifiers.
# - Documented measure definitions.
# - Traceable data sources.
# - Explicit reporting periods.
# - Suitable historical coverage.
# - Consistent geographic references.
# 
# These checks support downstream AI and forecasting applications but do not replace model-specific validation.
# 
# ## Expected Outputs
# 
# The notebook should produce:
# 
# 1. Gold schema validation results.
# 2. Dimensional integrity results.
# 3. Fact table reconciliation results.
# 4. Analytical measure validation results.
# 5. Geographic aggregation results.
# 6. Reporting-readiness results.
# 7. Data quality warnings and failures.
# 8. Overall Gold validation status.
# 
# Validation outcomes should be persisted in the approved operational monitoring structure.
# 
# ## Downstream Dependencies
# 
# Validated Gold datasets may be consumed by:
# 
# - Power BI dashboards.
# - Population-health analytics.
# - Forecasting pipelines.
# - Feature engineering workflows.
# - AI knowledge preparation.
# - Intervention planning applications.
# 
# ## Important Considerations
# 
# - Analytical measures require documented definitions.
# - Geographic aggregation must avoid double counting.
# - Rates and percentages are not generally additive.
# - Population denominators must be compatible with their numerators.
# - Suppressed values must not be treated as zero.
# - Historical comparisons must account for changing boundaries and definitions.
# - Failed critical validations should prevent publication to downstream consumers.
# 
# **Design principle:** Ensure that curated analytical datasets are accurate, explainable, traceable and trustworthy before publication.


# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
