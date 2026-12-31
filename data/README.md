# Data Directory

The source dataset is the World Bank Historical Commodity
Prices (Pink Sheet) monthly commodity-price dataset.

The project uses an existing long-format Parquet dataset
prepared using PySpark.

Original columns:

- period
- period_date
- commodity
- price

The dataset is uploaded to a Databricks Unity Catalog Volume:

/Volumes/workspace/default/session24_files/
commodity_project/landing/commodity_prices_long_parquet

The actual Parquet files are not committed to this repository.

To reproduce the project:

1. Obtain the appropriate World Bank monthly commodity data.
2. Prepare the long-format Parquet dataset.
3. Upload its Parquet part files to the Volume path above.
4. Execute the Databricks notebooks in the documented order.

Source:
https://www.worldbank.org/en/research/commodity-markets

