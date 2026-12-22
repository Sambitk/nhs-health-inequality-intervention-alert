# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # NB201 | Silver Transformation: Geography
# 
# **Project:** Population Health Intelligence Platform  
# **Layer:** Silver  
# **Notebook:** `NB201_Transform_Geography`  
# **Source:** `Lakehouse_Bronze`  
# **Target:** `Lakehouse_Silver`  
# **Operation:** Geography Standardisation and Harmonisation
# 
# ## Purpose
# 
# This notebook transforms raw ONS geographical reference data into standardised, validated geography datasets suitable for integration across the Population Health Intelligence Platform.
# 
# The objective is to establish consistent geographic identifiers and relationships while preserving their reference years and source lineage.
# 
# The resulting datasets provide the geographical foundation for demographic, deprivation, population and health indicator transformations.
# 
# ## Input Datasets
# 
# **Primary source:**
# 
# `geography_lookup_raw`
# 
# Produced by:
# 
# `NB007_Ingest_Geography`
# 
# Additional official geography reference datasets may be incorporated when required.
# 
# ## Source Documentation
# 
# | Resource | Link |
# |---|---|
# | ONS Geography Portal | https://geoportal.statistics.gov.uk/ |
# | ONS geography lookup | [OA to LSOA, MSOA and LAD lookup](https://geoportal.statistics.gov.uk/datasets/b9ca90c10aaa4b8d9791e9859a38ca67_0/explore) |
# 
# ## Processing Responsibilities
# 
# ### 1. Source Selection
# 
# - Select the approved Bronze ingestion snapshot.
# - Validate source availability.
# - Verify expected geography columns.
# - Preserve source lineage.
# 
# ### 2. Geography Standardisation
# 
# Standardise:
# 
# - Geography code column names.
# - Geography name column names.
# - Geography types.
# - Reference-year attributes.
# - Geographic relationship attributes.
# 
# Do not remove the original geography reference-year information.
# 
# ### 3. Geographic Relationships
# 
# Prepare relationships between:
# 
# - Output Areas.
# - LSOAs.
# - MSOAs.
# - Local Authority Districts.
# 
# Ensure that relationships reflect the source lookup's geographical vintage.
# 
# ### 4. Deduplication
# 
# Create distinct geography relationships at the intended analytical grain.
# 
# For example, multiple Output Areas may belong to the same LSOA.
# 
# Deduplication must preserve valid relationships rather than arbitrarily removing source records.
# 
# ### 5. Geography Validation
# 
# Validate:
# 
# - Geography identifier formats.
# - Missing codes.
# - Conflicting relationships.
# - Duplicate mapping keys.
# - Unexpected relationship cardinality.
# - Reference-year consistency.
# 
# ### 6. Geography Harmonisation
# 
# Where datasets use different geographical vintages, identify the need for explicit crosswalks.
# 
# Do not assume that LSOA 2011 and LSOA 2021 identifiers are interchangeable.
# 
# ### 7. Lineage
# 
# Preserve:
# 
# - Source dataset.
# - Source reference year.
# - Source ingestion identifier.
# - Transformation timestamp.
# - Mapping methodology.
# 
# ## Expected Outputs
# 
# Silver geography datasets should support:
# 
# - Standardised geography reference records.
# - LSOA-to-MSOA relationships.
# - LSOA-to-LAD relationships.
# - Geography names and reference years.
# - Mapping quality indicators.
# 
# Exact Delta table names should follow the agreed Silver naming convention.
# 
# ## Downstream Usage
# 
# Outputs support:
# 
# - NB202_Transform_Demographics.
# - NB203_Transform_Deprivation.
# - NB204_Transform_Health_Indicators.
# - Population integration.
# - Gold geography dimensions.
# - Geographic health inequality analysis.
# 
# ## Important Considerations
# 
# - Geography boundaries change over time.
# - Different sources may use different geography vintages.
# - Some mappings may be best-fit rather than exact.
# - NHS organisational geography requires separate reference data.
# - Geography joins must not unintentionally multiply analytical records.
# - Unmatched geography records must be reported.
# 
# **Design principle:** Establish a consistent, version-aware geographical reference framework without losing source geography semantics.


# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
