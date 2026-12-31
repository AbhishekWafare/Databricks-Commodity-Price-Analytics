# Databricks notebook source
# Step 2 — Create the project directories
# Run this in Cell 1:
# Project configuration

PROJECT_NAME = "Commodity Price Analytics"

VOLUME_ROOT = (
    "/Volumes/workspace/default/session24_files"
)

PROJECT_ROOT = (
    f"{VOLUME_ROOT}/commodity_project"
)

LANDING_PATH = f"{PROJECT_ROOT}/landing"

ARCHIVE_PATH = f"{PROJECT_ROOT}/archive"

REFERENCE_PATH = f"{PROJECT_ROOT}/reference"

# New Parquet source path

SOURCE_PARQUET_PATH = (
    f"{LANDING_PATH}/commodity_prices_long_parquet"
)

print("Project:", PROJECT_NAME)
print("Source:", SOURCE_PARQUET_PATH)

# COMMAND ----------

# Step 3 — Verify the directory structure
# Run Cell 2:
display(
    dbutils.fs.ls(PROJECT_ROOT)
)


# COMMAND ----------

# Step 3 — Verify the uploaded file
# Run Cell 3:
source_file = (
    f"{LANDING_PATH}/monthly_prices_source.csv"
)

files = dbutils.fs.ls(LANDING_PATH)

display(files)

# COMMAND ----------

# Also check file details:
for file in files:

    print("Name:", file.name)

    print("Size in bytes:", file.size)

# COMMAND ----------

# New Cell — Read the Parquet dataset
from pyspark.sql import functions as F

raw_df = spark.read.parquet(
    SOURCE_PARQUET_PATH
)

print("Parquet dataset loaded successfully.")

print("Columns:", raw_df.columns)

print("Total records:", raw_df.count())

raw_df.printSchema()

display(raw_df.limit(20))

# COMMAND ----------

# Step 2 — Normalize column headers
# Run Cell 5:
# Normalize column names

normalized_columns = [
    column.replace("\ufeff", "")
          .strip()
          .lower()
          .replace(" ", "_")
    for column in raw_df.columns
]

raw_df = raw_df.toDF(*normalized_columns)

print("Normalized columns:")
print(raw_df.columns)

# COMMAND ----------

# Step 3 — Check the expected columns
# Run Cell 6:
required_columns = {
    "period",
    "period_date",
    "commodity",
    "price"
}

missing_columns = (
    required_columns - set(raw_df.columns)
)

if missing_columns:

    raise ValueError(
        f"Required columns are missing: {missing_columns}. "
        f"Available columns: {raw_df.columns}. "
        "Use the processed long-format CSV from your PySpark project."
    )

if len(raw_df.columns) != len(set(raw_df.columns)):

    raise ValueError(
        "Duplicate column names detected after normalization."
    )

print("Dataset structure validated successfully.")

# COMMAND ----------

 
# Change D — Replace the profiling code
# Use the existing Parquet schema directly.

profile_df = raw_df.select(
    F.col("period"),
    F.col("period_date"),
    F.trim(F.col("commodity")).alias("commodity"),
    F.col("price")
)

source_profile = profile_df.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct("commodity").alias(
        "distinct_commodities"
    ),

    F.countDistinct("period_date").alias(
        "distinct_periods"
    ),

    F.sum(
        F.when(
            F.col("price").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_prices"),

    F.min("period_date").alias("earliest_period"),

    F.max("period_date").alias("latest_period"),

    F.min("price").alias("minimum_price"),

    F.max("price").alias("maximum_price")
)

display(source_profile)

# COMMAND ----------

# Change E — Duplicate validation
# This remains applicable. Use:

duplicate_records = (
    profile_df
    .filter(
        F.col("period_date").isNotNull()
        & F.col("commodity").isNotNull()
        & (F.col("commodity") != "")
    )
    .groupBy(
        "period_date",
        "commodity"
    )
    .agg(
        F.count("*").alias("record_count")
    )
    .filter(
        F.col("record_count") > 1
    )
)

display(duplicate_records)

print(
    "Duplicate combinations:",
    duplicate_records.count()
)

# COMMAND ----------

profile_df = (
    raw_df
    .select(
        F.trim(F.col("period")).alias("period_raw"),

        F.trim(F.col("period_date")).alias(
            "period_date_raw"
        ),

        F.trim(F.col("commodity")).alias(
            "commodity"
        ),

        F.trim(F.col("price")).alias(
            "price_raw"
        )
    )

    .withColumn(
        "period_date_parsed",
        F.expr(
            "try_cast(NULLIF(period_date_raw, '') AS DATE)"
        )
    )

    .withColumn(
        "price_numeric",
        F.expr(
            "try_cast(NULLIF(price_raw, '') AS DOUBLE)"
        )
    )
)

display(profile_df.limit(20))

# COMMAND ----------

source_profile = profile_df.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct("commodity").alias(
        "distinct_commodities"
    ),

    F.countDistinct("period_date_parsed").alias(
        "distinct_periods"
    ),

    F.sum(
        F.when(
            F.col("price_numeric").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_or_invalid_prices"),

    F.sum(
        F.when(
            F.col("period_date_parsed").isNull(),
            1
        ).otherwise(0)
    ).alias("invalid_period_dates"),

    F.min("period_date_parsed").alias(
        "earliest_period"
    ),

    F.max("period_date_parsed").alias(
        "latest_period"
    ),

    F.min("price_numeric").alias(
        "minimum_price"
    ),

    F.max("price_numeric").alias(
        "maximum_price"
    )
)

display(source_profile)

# COMMAND ----------

# Step 4 — Check for unusual price values
# Run Cell 12:

price_issues = profile_df.filter(
    F.col("price_numeric") < 0
)

display(price_issues)

print(
    "Negative price records:",
    price_issues.count()
)

# COMMAND ----------

# Step 5 — Check commodity distribution
# Run Cell 13:
commodity_distribution = (
    profile_df

    .groupBy("commodity")

    .agg(
        F.count("*").alias("total_records"),

        F.sum(
            F.when(
                F.col("price_numeric").isNull(),
                1
            ).otherwise(0)
        ).alias("missing_prices")
    )

    .orderBy(F.desc("total_records"))
)

display(commodity_distribution)

# COMMAND ----------

# Cell 14 — Project configuration
# Project metadata

PROJECT_CONFIG = {
    "project_name": "Commodity Price Analytics",

    "source_name": "World Bank Historical Commodity Prices",

    "source_format": "Parquet",

    "source_file": "commodity_prices_long_parquet",

    "source_path": SOURCE_PARQUET_PATH,

    "catalog": "workspace",

    "schema": "default",

    "volume": "session24_files",

    "landing_path": LANDING_PATH,

    "bronze_table": (
        "workspace.default.session36_commodity_bronze"
    ),

    "silver_table": (
        "workspace.default.session36_commodity_silver"
    ),

    "quarantine_table": (
        "workspace.default.session36_commodity_quarantine"
    ),

    "gold_monthly_table": (
        "workspace.default.session36_commodity_gold_monthly"
    ),

    "gold_annual_table": (
        "workspace.default.session36_commodity_gold_annual"
    )
}

for key, value in PROJECT_CONFIG.items():

    print(f"{key}: {value}")

# COMMAND ----------

