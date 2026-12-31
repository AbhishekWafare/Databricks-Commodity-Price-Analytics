# Databricks notebook source
# Cell 1 — Configure source and target tables

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Bronze source

BRONZE_TABLE = (
    "workspace.default.session36_commodity_bronze"
)

# Silver target

SILVER_TABLE = (
    "workspace.default.session36_commodity_silver"
)

# Quarantine target

QUARANTINE_TABLE = (
    "workspace.default.session36_commodity_quarantine"
)

print("Bronze source:", BRONZE_TABLE)

print("Silver target:", SILVER_TABLE)

print("Quarantine target:", QUARANTINE_TABLE)

# COMMAND ----------

# Cell 2 — Read Bronze Delta table

bronze_df = spark.read.table(
    BRONZE_TABLE
)

print("Bronze data loaded successfully.")

print("Total records:", bronze_df.count())

bronze_df.printSchema()

display(bronze_df.limit(10))

# COMMAND ----------

# Cell 3 — Validate Bronze source schema

required_columns = {
    "period",
    "period_date",
    "commodity",
    "price",
    "_source_file",
    "_source_file_path",
    "_ingested_at",
    "_batch_id"
}

missing_columns = (
    required_columns - set(bronze_df.columns)
)

if missing_columns:

    raise ValueError(
        f"Missing Bronze columns: {missing_columns}"
    )

expected_types = {
    "period": "string",
    "period_date": "date",
    "commodity": "string",
    "price": "double"
}

actual_types = dict(bronze_df.dtypes)

schema_mismatches = {
    column: {
        "expected": expected,
        "actual": actual_types.get(column)
    }
    for column, expected in expected_types.items()
    if actual_types.get(column) != expected
}

if schema_mismatches:

    raise ValueError(
        f"Schema mismatches: {schema_mismatches}"
    )

print("Bronze schema validation successful.")

# COMMAND ----------

# Cell 4 — Normalize text and missing prices

normalized_df = (
    bronze_df

    # Standardize period label
    .withColumn(
        "period",
        F.trim(F.col("period"))
    )

    # Standardize commodity name
    .withColumn(
        "commodity",
        F.regexp_replace(
            F.trim(F.col("commodity")),
            r"\s+",
            " "
        )
    )

    # Convert floating-point NaN to NULL
    .withColumn(
        "price",
        F.when(
            F.col("price").isNull()
            | F.isnan(F.col("price")),
            F.lit(None).cast("double")
        ).otherwise(F.col("price"))
    )
)

display(
    normalized_df.limit(20)
)

# COMMAND ----------

# Cell 5 — Create normalized commodity key

normalized_df = (
    normalized_df

    .withColumn(
        "_commodity_key",
        F.lower(
            F.trim(F.col("commodity"))
        )
    )
)

display(
    normalized_df.select(
        "commodity",
        "_commodity_key"
    ).distinct()
)

# COMMAND ----------

# Cell 6 — Detect duplicate business keys

duplicate_window = (
    Window
    .partitionBy(
        "period_date",
        "_commodity_key"
    )
)

key_is_valid = (
    F.col("period_date").isNotNull()
    & F.col("_commodity_key").isNotNull()
    & (F.col("_commodity_key") != "")
)

normalized_df = (
    normalized_df

    .withColumn(
        "_duplicate_count",

        F.when(
            key_is_valid,

            F.count("*").over(
                duplicate_window
            )

        ).otherwise(F.lit(0))
    )
)

display(
    normalized_df.select(
        "period_date",
        "commodity",
        "price",
        "_duplicate_count"
    )
)

# COMMAND ----------

# Cell 7 — Duplicate key summary

duplicate_keys_df = (
    normalized_df

    .filter(
        F.col("_duplicate_count") > 1
    )

    .groupBy(
        "period_date",
        "_commodity_key"
    )

    .agg(
        F.count("*").alias("duplicate_records"),

        F.collect_set("price").alias(
            "observed_prices"
        ),

        F.collect_set("_source_file").alias(
            "source_files"
        )
    )

    .orderBy(
        "period_date",
        "_commodity_key"
    )
)

display(duplicate_keys_df)

print(
    "Duplicate record count:",
    normalized_df.filter(
        F.col("_duplicate_count") > 1
    ).count()
)

print(
    "Duplicate key groups:",
    duplicate_keys_df.count()
)

# COMMAND ----------

# Cell 8 — Apply data quality rules

quality_df = (
    normalized_df

    .withColumn(
        "dq_reasons",

        F.concat_ws(
            "; ",

            F.when(
                F.col("period").isNull()
                | (F.col("period") == ""),
                F.lit("missing_period_label")
            ),

            F.when(
                F.col("period_date").isNull(),
                F.lit("invalid_period_date")
            ),

            F.when(
                F.col("commodity").isNull()
                | (F.col("commodity") == ""),
                F.lit("missing_commodity")
            ),

            F.when(
                F.col("_duplicate_count") > 1,
                F.lit("duplicate_commodity_month")
            )
        )
    )
)

display(
    quality_df.select(
        "period",
        "period_date",
        "commodity",
        "price",
        "_duplicate_count",
        "dq_reasons"
    )
)

# COMMAND ----------

# Cell 9 — Track price availability

quality_df = (
    quality_df

    .withColumn(
        "price_status",

        F.when(
            F.col("price").isNull(),
            F.lit("MISSING_PRICE")
        )

        .otherwise(
            F.lit("AVAILABLE")
        )
    )
)

display(
    quality_df.select(
        "commodity",
        "period_date",
        "price",
        "price_status",
        "dq_reasons"
    )
)

# COMMAND ----------

# Cell 10 — Create Silver DataFrame

silver_df = (
    quality_df

    .filter(
        F.col("dq_reasons") == ""
    )

    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )

    # Remove internal validation columns
    .drop(
        "_commodity_key",
        "_duplicate_count",
        "dq_reasons"
    )
)

print(
    "Silver record count:",
    silver_df.count()
)

silver_df.printSchema()

display(
    silver_df.limit(20)
)

# COMMAND ----------

# Cell 11 — Create Quarantine DataFrame

quarantine_df = (
    quality_df

    .filter(
        F.col("dq_reasons") != ""
    )

    .withColumn(
        "quarantine_reason",
        F.col("dq_reasons")
    )

    .withColumn(
        "duplicate_count",
        F.col("_duplicate_count")
    )

    .withColumn(
        "_quarantined_at",
        F.current_timestamp()
    )

    # Remove internal helper columns
    .drop(
        "_commodity_key",
        "_duplicate_count",
        "dq_reasons"
    )
)

print(
    "Quarantine record count:",
    quarantine_df.count()
)

quarantine_df.printSchema()

display(
    quarantine_df.limit(20)
)

# COMMAND ----------

# Cell 12 — Data quality summary

bronze_count = bronze_df.count()

silver_count = silver_df.count()

quarantine_count = quarantine_df.count()

reconciliation_count = (
    silver_count + quarantine_count
)

quality_summary = spark.createDataFrame(
    [
        ("Bronze", bronze_count),
        ("Silver", silver_count),
        ("Quarantine", quarantine_count),
        ("Silver + Quarantine", reconciliation_count)
    ],
    ["layer", "record_count"]
)

display(quality_summary)

# COMMAND ----------

# Cell 13 — Validate record reconciliation

if bronze_count != reconciliation_count:

    raise ValueError(
        "Record reconciliation failed. "
        f"Bronze={bronze_count}, "
        f"Silver={silver_count}, "
        f"Quarantine={quarantine_count}"
    )

print("Record reconciliation successful.")

print(
    "All Bronze records are accounted for "
    "in Silver and Quarantine."
)

# COMMAND ----------

# Cell 14 — Save Silver Delta table

(
    silver_df.write

    .format("delta")

    .mode("overwrite")

    .option(
        "overwriteSchema",
        "true"
    )

    .saveAsTable(SILVER_TABLE)
)

print("Silver Delta table created successfully.")

print("Target:", SILVER_TABLE)

# COMMAND ----------

# Cell 15 — Save Quarantine Delta table

(
    quarantine_df.write

    .format("delta")

    .mode("overwrite")

    .option(
        "overwriteSchema",
        "true"
    )

    .saveAsTable(QUARANTINE_TABLE)
)

print("Quarantine Delta table created successfully.")

print("Target:", QUARANTINE_TABLE)

# COMMAND ----------

# Cell 16 — Read persisted tables

silver_table_df = spark.table(
    SILVER_TABLE
)

quarantine_table_df = spark.table(
    QUARANTINE_TABLE
)

print(
    "Saved Silver records:",
    silver_table_df.count()
)

print(
    "Saved Quarantine records:",
    quarantine_table_df.count()
)

display(
    silver_table_df.limit(10)
)

display(
    quarantine_table_df.limit(10)
)

# COMMAND ----------

# Cell 17 — Reconcile persisted tables

persisted_bronze_count = (
    spark.table(BRONZE_TABLE).count()
)

persisted_silver_count = (
    silver_table_df.count()
)

persisted_quarantine_count = (
    quarantine_table_df.count()
)

total_output_count = (
    persisted_silver_count
    + persisted_quarantine_count
)

print("Bronze:", persisted_bronze_count)

print("Silver:", persisted_silver_count)

print("Quarantine:", persisted_quarantine_count)

print("Silver + Quarantine:", total_output_count)

if persisted_bronze_count != total_output_count:

    raise ValueError(
        "Persisted record counts do not reconcile."
    )

print("Persisted record reconciliation successful.")

# COMMAND ----------

# Cell 18 — Validate unique commodity-month keys

silver_duplicate_check = (
    silver_table_df

    .withColumn(
        "_commodity_key",
        F.lower(
            F.trim(F.col("commodity"))
        )
    )

    .groupBy(
        "period_date",
        "_commodity_key"
    )

    .agg(
        F.count("*").alias("record_count")
    )

    .filter(
        F.col("record_count") > 1
    )
)

display(silver_duplicate_check)

duplicate_key_count = (
    silver_duplicate_check.count()
)

print(
    "Duplicate Silver keys:",
    duplicate_key_count
)

if duplicate_key_count > 0:

    raise ValueError(
        "Silver contains duplicate commodity-month keys."
    )

print("Silver uniqueness validation successful.")

# COMMAND ----------

# Cell 19 — Validate Silver mandatory fields

silver_field_metrics = silver_table_df.agg(

    F.sum(
        F.when(
            F.col("period").isNull()
            | (F.trim("period") == ""),
            1
        ).otherwise(0)
    ).alias("missing_period"),

    F.sum(
        F.when(
            F.col("period_date").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_period_date"),

    F.sum(
        F.when(
            F.col("commodity").isNull()
            | (F.trim("commodity") == ""),
            1
        ).otherwise(0)
    ).alias("missing_commodity"),

    F.sum(
        F.when(
            F.col("_source_file").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_source_file")
)

display(silver_field_metrics)

# COMMAND ----------

# Cell 20 — Check missing price preservation

bronze_missing_count = (
    bronze_df
    .filter(F.col("price").isNull() | F.isnan("price"))
    .count()
)

silver_missing_count = (
    silver_table_df
    .filter(F.col("price").isNull())
    .count()
)

quarantine_missing_count = (
    quarantine_table_df
    .filter(F.col("price").isNull())
    .count()
)

print(
    "Bronze missing prices:",
    bronze_missing_count
)

print(
    "Silver missing prices:",
    silver_missing_count
)

print(
    "Quarantine missing prices:",
    quarantine_missing_count
)

print(
    "Total output missing prices:",
    silver_missing_count + quarantine_missing_count
)

if bronze_missing_count != (
    silver_missing_count + quarantine_missing_count
):

    raise ValueError(
        "Missing-price reconciliation failed."
    )

print("Missing-price preservation validated.")

# COMMAND ----------

# Cell 21 — Price availability summary

price_status_summary = (
    silver_table_df

    .groupBy("price_status")

    .agg(
        F.count("*").alias("total_records"),

        F.countDistinct("commodity").alias(
            "commodity_count"
        )
    )

    .orderBy("price_status")
)

display(price_status_summary)

# COMMAND ----------

# Cell 22 — Quarantine reason summary

quarantine_summary = (
    quarantine_table_df

    .groupBy("quarantine_reason")

    .agg(
        F.count("*").alias("total_records")
    )

    .orderBy(F.desc("total_records"))
)

display(quarantine_summary)

# COMMAND ----------

# Cell 23 — Commodity-wise Silver profile

silver_commodity_summary = (
    silver_table_df

    .groupBy("commodity")

    .agg(
        F.count("*").alias("total_records"),

        F.sum(
            F.when(
                F.col("price_status") == "AVAILABLE",
                1
            ).otherwise(0)
        ).alias("available_prices"),

        F.sum(
            F.when(
                F.col("price_status") == "MISSING_PRICE",
                1
            ).otherwise(0)
        ).alias("missing_prices"),

        F.min("period_date").alias(
            "first_period"
        ),

        F.max("period_date").alias(
            "last_period"
        )
    )

    .orderBy(F.desc("total_records"))
)

display(silver_commodity_summary)

# COMMAND ----------

# Cell 24 — Negative-price investigation

negative_price_records = (
    silver_table_df
    .filter(F.col("price") < 0)
)

display(negative_price_records)

print(
    "Negative prices retained in Silver:",
    negative_price_records.count()
)

# COMMAND ----------

# Cell 25 — Compare commodity counts

bronze_commodity_count = (
    bronze_df
    .select("commodity")
    .distinct()
    .count()
)

silver_commodity_count = (
    silver_table_df
    .select("commodity")
    .distinct()
    .count()
)

print(
    "Distinct commodities in Bronze:",
    bronze_commodity_count
)

print(
    "Distinct commodities in Silver:",
    silver_commodity_count
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.session36_commodity_silver
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.session36_commodity_quarantine
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Step 29 — Check price availability
# MAGIC SELECT
# MAGIC     price_status,
# MAGIC     COUNT(*) AS total_records
# MAGIC FROM workspace.default.session36_commodity_silver
# MAGIC GROUP BY price_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Step 30 — Check missing prices by commodity
# MAGIC SELECT
# MAGIC     commodity,
# MAGIC     COUNT(*) AS total_records,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN price IS NULL THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS missing_prices
# MAGIC FROM workspace.default.session36_commodity_silver
# MAGIC GROUP BY commodity
# MAGIC ORDER BY missing_prices DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Step 31 — Inspect table schemas
# MAGIC DESCRIBE TABLE
# MAGIC workspace.default.session36_commodity_silver;
# MAGIC
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC workspace.default.session36_commodity_quarantine;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Step 32 — Inspect Delta table details
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_silver;
# MAGIC
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_quarantine;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Step 33 — Inspect Delta history
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.default.session36_commodity_silver;
# MAGIC
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.default.session36_commodity_quarantine;

# COMMAND ----------

# Step 35 — Verify the final counts

# Final reprocessing validation

final_bronze_count = (
    spark.table(BRONZE_TABLE).count()
)

final_silver_count = (
    spark.table(SILVER_TABLE).count()
)

final_quarantine_count = (
    spark.table(QUARANTINE_TABLE).count()
)

print("Bronze:", final_bronze_count)

print("Silver:", final_silver_count)

print("Quarantine:", final_quarantine_count)

print(
    "Output total:",
    final_silver_count + final_quarantine_count
)

assert (
    final_bronze_count
    == final_silver_count + final_quarantine_count
), "Reconciliation failed!"

print("Silver reprocessing successful.")

# COMMAND ----------

