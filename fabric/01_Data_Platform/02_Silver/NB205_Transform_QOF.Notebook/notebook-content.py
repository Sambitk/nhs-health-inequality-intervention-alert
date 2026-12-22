# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # NB205 | Silver Transformation: Quality and Outcomes Framework
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Silver  
# **Notebook:** `NB205_Transform_QOF`  
# **Source:** `Lakehouse_Bronze`  
# **Target:** `Lakehouse_Silver`  
# **Operation:** QOF Data Standardisation
# 
# ## Purpose
# 
# This notebook transforms raw Quality and Outcomes Framework data into standardised datasets suitable for primary-care and population-health analysis.
# 
# The objective is to prepare disease prevalence, clinical achievement and related QOF measures for consistent interpretation and integration with wider healthcare datasets.
# 
# ## Input Datasets
# 
# Primary sources:
# 
# - Bronze QOF data.
# - Approved organisational reference data.
# - Silver geography reference data, where applicable.
# 
# Produced by:
# 
# - `NB005_Ingest_QOF`
# - `NB201_Transform_Geography`
# 
# ## Source Documentation
# 
# | Resource | Link |
# |---|---|
# | QOF online database | https://qof.digital.nhs.uk/index.asp |
# | QOF publication | [QOF 2025–26](https://digital.nhs.uk/data-and-information/publications/statistical/quality-and-outcomes-framework-achievement-prevalence-and-exceptions-data/2025-26) |
# | Technical annex | [QOF Technical Documentation](https://digital.nhs.uk/data-and-information/publications/statistical/quality-and-outcomes-framework-achievement-prevalence-and-exceptions-data/2025-26/technical-annex) |
# 
# ## Processing Responsibilities
# 
# ### 1. Source Selection
# 
# - Select the approved QOF reporting year.
# - Validate source dataset availability.
# - Preserve source publication metadata.
# - Preserve source ingestion lineage.
# 
# ### 2. Column Standardisation
# 
# Standardise available fields including:
# 
# - GP practice identifier.
# - Clinical indicator identifier.
# - Reporting year.
# - Disease register.
# - Prevalence measure.
# - Achievement measure.
# - Personalised care adjustments.
# 
# ### 3. Clinical Indicator Standardisation
# 
# Prepare consistent indicator references.
# 
# Preserve:
# 
# - Indicator identifiers.
# - Clinical domains.
# - Indicator descriptions.
# - Reporting-year definitions.
# - Available achievement measures.
# 
# ### 4. Disease Prevalence Measures
# 
# Standardise:
# 
# - Disease register counts.
# - Available prevalence percentages.
# - Practice population references.
# - Reporting-year attributes.
# 
# Do not recalculate prevalence unless the appropriate denominator is available and the calculation is explicitly defined.
# 
# ### 5. Organisational Integration
# 
# Integrate GP practice and organisational identifiers using approved reference data.
# 
# Validate:
# 
# - Organisation identifier validity.
# - Reporting-period compatibility.
# - Missing organisation mappings.
# - Changes in organisational structure.
# 
# ### 6. Data Quality
# 
# Validate:
# 
# - Missing practice identifiers.
# - Duplicate observation keys.
# - Invalid numeric values.
# - Reporting-year consistency.
# - Indicator availability.
# - Source-to-target reconciliation.
# 
# ### 7. Statistical Interpretation
# 
# Preserve distinctions between:
# 
# - Disease prevalence.
# - Achievement.
# - Personalised care adjustments.
# - Clinical register counts.
# 
# Do not treat achievement percentages as direct measures of disease prevalence or clinical outcomes.
# 
# ### 8. Lineage
# 
# Preserve:
# 
# - QOF reporting year.
# - Source publication.
# - Practice identifier.
# - Indicator identifier.
# - Source ingestion identifier.
# - Transformation timestamp.
# 
# ## Expected Outputs
# 
# Silver QOF datasets containing:
# 
# - Standardised clinical indicators.
# - Disease prevalence observations.
# - Achievement measures.
# - Organisational identifiers.
# - Reporting-year attributes.
# - Source lineage.
# 
# ## Downstream Usage
# 
# Outputs support:
# 
# - Primary-care variation analysis.
# - Chronic disease prevalence analysis.
# - Population-health intelligence.
# - Health inequality analytical marts.
# - Healthcare demand modelling.
# - Risk feature engineering.
# 
# ## Important Considerations
# 
# - QOF prevalence represents recorded disease prevalence.
# - Indicator definitions can change between years.
# - Practice populations may change.
# - Organisational mappings are time-dependent.
# - Personalised care adjustments require careful interpretation.
# - QOF achievement should not be treated as a direct measure of clinical effectiveness.
# 
# **Design principle:** Standardise QOF measures while preserving their clinical definitions, reporting periods and organisational context.


# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
