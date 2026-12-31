architecture_diagram.md
------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Document each layer:
Layer		Input							Processing															Output
Source		World Bank historical data		Existing wide-to-long conversion in your earlier PySpark project	Long-format Parquet
Landing		Long-format Parquet				File storage in Unity Catalog Volume								Landing directory
Bronze		Landing Parquet					Add source and ingestion metadata									Bronze Delta
Silver		Bronze Delta					Standardization, validation, deduplication							Silver and Quarantine Delta
Gold		Silver Delta					Monthly and annual calculations										Two Gold Delta tables
Validation	All project tables				Reconciliation and formula checks									Validation results Delta


------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Document the Lakeflow Job
Your job is:
Session40_Commodity_Analytics_Pipeline

Its task configuration is:

Task					Notebook	Depends on
bronze_ingestion		Session 37	None
silver_transformation	Session 38	Bronze
gold_aggregation		Session 39	Silver
data_validation			Session 41	Gold

Job parameter:
batch_id = commodity_{{job.run_id}}

Write down the actual task dependencies as configured in your Databricks workspace.

------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------