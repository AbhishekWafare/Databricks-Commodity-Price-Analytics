# Databricks notebook source
# Cell 1 — Configure source, target and batch ID

from pyspark.sql import functions as F

# Create widget for manual and job execution

dbutils.widgets.text(
    "batch_id",
    "session37_manual_load",
    "Batch ID"
)

# Read batch ID

BATCH_ID = dbutils.widgets.get("batch_id")

# Source path

SOURCE_PARQUET_PATH = (
    "/Volumes/workspace/default/session24_files/"
    "commodity_project/landing/"
    "commodity_prices_long_parquet"
)

# Bronze target

BRONZE_TABLE = (
    "workspace.default.session36_commodity_bronze"
)

print("Source:", SOURCE_PARQUET_PATH)

print("Target:", BRONZE_TABLE)

print("Batch ID:", BATCH_ID)

# COMMAND ----------

# Step 3 — Verify the source files
# Cell 2 — Inspect the landing directory
# Cell 2 — List source files

source_files = dbutils.fs.ls(
    SOURCE_PARQUET_PATH
)

display(source_files)

parquet_files = [
    file
    for file in source_files
    if file.name.lower().endswith(".parquet")
]

print(
    "Number of Parquet files:",
    len(parquet_files)
)

print(
    "Total file size (bytes):",
    sum(file.size for file in parquet_files)
)

if len(parquet_files) == 0:

    raise ValueError(
        "No Parquet files found. "
        "Check the uploaded source directory."
    )

# COMMAND ----------

# Step 4 — Read the Parquet data
# Cell 3 — Read source dataset
# Cell 3 — Read Parquet dataset

source_df = (
    spark.read
    .format("parquet")
    .load(SOURCE_PARQUET_PATH)
)

print("Source data loaded successfully.")

print("Source record count:", source_df.count())

source_df.printSchema()

display(source_df.limit(10))

# COMMAND ----------

# Step 5 — Validate the input schema
# Cell 4 — Check required columns and types
# Cell 4 — Validate source schema

EXPECTED_SCHEMA = {
    "period": "string",
    "period_date": "date",
    "commodity": "string",
    "price": "double"
}

actual_schema = dict(source_df.dtypes)

missing_columns = (
    set(EXPECTED_SCHEMA) - set(actual_schema)
)

if missing_columns:

    raise ValueError(
        f"Missing columns: {missing_columns}"
    )

schema_mismatches = {
    column: {
        "expected": expected_type,
        "actual": actual_schema.get(column)
    }
    for column, expected_type in EXPECTED_SCHEMA.items()
    if actual_schema.get(column) != expected_type
}

if schema_mismatches:

    raise ValueError(
        f"Schema mismatch: {schema_mismatches}"
    )

print("Source schema validation successful.")

# COMMAND ----------

# Step 6 — Capture source-file metadata
# Cell 5 — Add source-file information
# Cell 5 — Capture source-file metadata

source_with_metadata_df = (
    spark.read
    .format("parquet")
    .load(SOURCE_PARQUET_PATH)

    .select(
        "*",

        F.col("_metadata.file_name").alias(
            "_source_file"
        ),

        F.col("_metadata.file_path").alias(
            "_source_file_path"
        )
    )
)

display(
    source_with_metadata_df.limit(10)
)

# COMMAND ----------

# Step 7 — Add ingestion timestamp and batch ID
# Cell 6 — Add ingestion metadata
# Cell 6 — Add ingestion timestamp and batch ID

bronze_df = (
    source_with_metadata_df

    .withColumn(
        "_ingested_at",
        F.current_timestamp()
    )

    .withColumn(
        "_batch_id",
        F.lit(BATCH_ID)
    )
)

print("Bronze DataFrame prepared.")

bronze_df.printSchema()

display(
    bronze_df.limit(10)
)

# COMMAND ----------

# Step 8 — Inspect the final Bronze DataFrame
# Cell 7
# Cell 7 — Inspect the Bronze DataFrame

print("Total records:", bronze_df.count())

print("Total columns:", len(bronze_df.columns))

print("Column names:")

for column in bronze_df.columns:

    print(column)

# COMMAND ----------

# Step 9 — Write the Bronze Delta table
# Cell 8 — Initial Bronze ingestion
# Cell 8 — Write Bronze Delta table

(
    bronze_df.write

    .format("delta")

    .mode("overwrite")

    .option(
        "overwriteSchema",
        "true"
    )

    .saveAsTable(BRONZE_TABLE)
)

print("Bronze Delta table created successfully.")

print("Target table:", BRONZE_TABLE)

# COMMAND ----------

# Step 10 — Read the Bronze table
# Cell 9
# Cell 9 — Read Bronze table

bronze_table_df = spark.read.table(
    BRONZE_TABLE
)

print("Bronze table loaded.")

bronze_table_df.printSchema()

display(
    bronze_table_df.limit(20)
)

# COMMAND ----------

# Step 11 — Compare source and Bronze row counts
# Cell 10
# Cell 10 — Source vs Bronze count validation

source_count = source_df.count()

bronze_count = bronze_table_df.count()

print("Source record count:", source_count)

print("Bronze record count:", bronze_count)

print(
    "Difference:",
    source_count - bronze_count
)

if source_count != bronze_count:

    raise ValueError(
        "Source and Bronze record counts do not match."
    )

print("Row count validation successful.")

# COMMAND ----------

# Step 12 — Validate ingestion metadata
# Cell 11
# Cell 11 — Validate metadata columns

metadata_metrics = bronze_table_df.agg(

    F.count("*").alias("total_records"),

    F.sum(
        F.when(
            F.col("_source_file").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_source_files"),

    F.sum(
        F.when(
            F.col("_source_file_path").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_source_paths"),

    F.sum(
        F.when(
            F.col("_ingested_at").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_ingestion_timestamps"),

    F.sum(
        F.when(
            F.col("_batch_id").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_batch_ids")
)

display(metadata_metrics)

# COMMAND ----------

# Step 13 — Check ingestion batch information
# Cell 12
# Cell 12 — Batch-level summary

batch_summary = (
    bronze_table_df

    .groupBy("_batch_id")

    .agg(
        F.count("*").alias("total_records"),

        F.countDistinct(
            "_source_file"
        ).alias("source_files"),

        F.min(
            "_ingested_at"
        ).alias("first_ingested_at"),

        F.max(
            "_ingested_at"
        ).alias("last_ingested_at")
    )
)

display(batch_summary)

# COMMAND ----------

# Cell 13 — Records per source file

file_summary = (
    bronze_table_df

    .groupBy("_source_file")

    .agg(
        F.count("*").alias("total_records"),

        F.min("period_date").alias(
            "earliest_period"
        ),

        F.max("period_date").alias(
            "latest_period"
        )
    )

    .orderBy("_source_file")
)

display(file_summary)

# COMMAND ----------

# Cell 14 — Check missing prices

price_metrics = bronze_table_df.agg(

    F.count("*").alias("total_records"),

    F.sum(
        F.when(
            F.col("price").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_prices"),

    F.sum(
        F.when(
            F.isnan("price"),
            1
        ).otherwise(0)
    ).alias("nan_prices")
)

display(price_metrics)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE
# MAGIC workspace.default.session36_commodity_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.default.session36_commodity_bronze;

# COMMAND ----------

# Step 20 — Verify the result

# Verify safe full-snapshot rerun

bronze_after_rerun = spark.table(BRONZE_TABLE)

print(
    "Bronze records after rerun:",
    bronze_after_rerun.count()
)

print(
    "Expected source records:",
    source_df.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.default.session36_commodity_bronze;

# COMMAND ----------

