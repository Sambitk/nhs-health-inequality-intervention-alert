# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # NB206 | Silver Transformation: NHS Workforce
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Silver  
# **Notebook:** `NB206_Transform_Workforce`  
# **Source:** `Lakehouse_Bronze`  
# **Target:** `Lakehouse_Silver`  
# **Operation:** Workforce Data Standardisation
# 
# ## Purpose
# 
# This notebook transforms raw NHS workforce statistics into standardised datasets suitable for healthcare resource and capacity analysis.
# 
# The objective is to establish consistent workforce measures, organisational identifiers, staff classifications and reporting periods.
# 
# The transformed data supports analysis of workforce distribution and its relationship with population needs.
# 
# ## Input Datasets
# 
# Primary sources:
# 
# - Bronze NHS workforce data.
# - Approved organisational reference data.
# - Silver geography reference data, where applicable.
# 
# Produced by:
# 
# - `NB006_Ingest_Workforce`
# - `NB201_Transform_Geography`
# 
# ## Source Documentation
# 
# | Resource | Link |
# |---|---|
# | NHS workforce statistics | [NHS Workforce Statistics](https://digital.nhs.uk/data-and-information/publications/statistical/nhs-workforce-statistics/january-2026) |
# | Example publication | [January 2026 workforce statistics](https://digital.nhs.uk/data-and-information/publications/statistical/nhs-workforce-statistics/january-2026) |
# 
# ## Processing Responsibilities
# 
# ### 1. Source Selection
# 
# - Select the approved workforce publication.
# - Identify reporting periods.
# - Validate source availability.
# - Preserve source ingestion lineage.
# 
# ### 2. Workforce Measure Standardisation
# 
# Standardise available measures including:
# 
# - Headcount.
# - Full-time equivalent.
# - Staff group.
# - Staff classification.
# - Organisation identifier.
# - Reporting period.
# 
# ### 3. Staff Classification
# 
# Prepare consistent staff categories.
# 
# Preserve distinctions between:
# 
# - Medical staff.
# - Nursing staff.
# - Allied health professionals.
# - Other clinical staff.
# - Non-clinical staff.
# 
# Only create mappings supported by the source classifications.
# 
# ### 4. Reporting Period Standardisation
# 
# Standardise:
# 
# - Reporting month.
# - Reporting year.
# - Period start and end dates, where appropriate.
# - Source publication version.
# 
# ### 5. Organisational Integration
# 
# Map workforce observations to approved organisational references.
# 
# Validate:
# 
# - Organisation identifiers.
# - Organisation types.
# - Reporting-period compatibility.
# - Missing mappings.
# - Organisational changes.
# 
# ### 6. Workforce Measure Validation
# 
# Validate:
# 
# - Non-negative workforce counts.
# - Valid FTE measures.
# - Missing staff classifications.
# - Duplicate business keys.
# - Reporting-period completeness.
# - Source-to-target reconciliation.
# 
# ### 7. Geography Integration
# 
# Where supported by the source data, associate workforce observations with approved geographic references.
# 
# Do not assume that an NHS organisation's location represents the geographical distribution of its services or workforce.
# 
# ### 8. Lineage
# 
# Preserve:
# 
# - Source publication.
# - Reporting period.
# - Organisation identifier.
# - Workforce classification.
# - Source ingestion identifier.
# - Transformation timestamp.
# 
# ## Expected Outputs
# 
# Silver workforce datasets containing:
# 
# - Standardised workforce observations.
# - Headcount measures.
# - FTE measures.
# - Staff classifications.
# - Organisational references.
# - Reporting periods.
# - Source lineage.
# 
# ## Downstream Usage
# 
# Outputs support:
# 
# - Healthcare resource analysis.
# - Workforce distribution analysis.
# - Capacity trend analysis.
# - Workforce-to-population comparisons.
# - Healthcare demand and capacity forecasting.
# - Health inequality intelligence.
# 
# ## Important Considerations
# 
# - Headcount and FTE are different measures.
# - FTE should not automatically be interpreted as available clinical capacity.
# - Workforce classifications may change.
# - Organisational boundaries may change.
# - Hospital and Community Health Services workforce data does not cover all primary-care staff.
# - Geographic allocation must be based on documented organisational mappings.
# - Workforce-to-population ratios require compatible geographic coverage.
# 
# **Design principle:** Produce consistent workforce measures while preserving organisational, temporal and statistical definitions.


# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
