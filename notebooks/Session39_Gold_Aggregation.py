# Databricks notebook source
# Cell 1 — Configure source and target tables

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Silver source table

SILVER_TABLE = (
    "workspace.default.session36_commodity_silver"
)

# Gold monthly target

GOLD_MONTHLY_TABLE = (
    "workspace.default.session36_commodity_gold_monthly"
)

# Gold annual target

GOLD_ANNUAL_TABLE = (
    "workspace.default.session36_commodity_gold_annual"
)

print("Silver source:", SILVER_TABLE)

print("Gold monthly target:", GOLD_MONTHLY_TABLE)

print("Gold annual target:", GOLD_ANNUAL_TABLE)

# COMMAND ----------

# Cell 2 — Read Silver records

silver_df = spark.read.table(
    SILVER_TABLE
)

print("Silver data loaded successfully.")

print("Total records:", silver_df.count())

silver_df.printSchema()

display(silver_df.limit(10))

# COMMAND ----------

# Cell 3 — Validate Silver input

required_columns = {
    "period",
    "period_date",
    "commodity",
    "price",
    "price_status"
}

missing_columns = (
    required_columns - set(silver_df.columns)
)

if missing_columns:

    raise ValueError(
        f"Missing Silver columns: {missing_columns}"
    )

silver_count = silver_df.count()

invalid_keys = silver_df.filter(
    F.col("period_date").isNull()
    | F.col("commodity").isNull()
    | (F.trim(F.col("commodity")) == "")
)

invalid_key_count = invalid_keys.count()

if invalid_key_count > 0:

    raise ValueError(
        f"Silver contains {invalid_key_count} "
        "records with invalid analytical keys."
    )

duplicate_keys = (
    silver_df
    .withColumn(
        "_commodity_key",
        F.lower(F.trim("commodity"))
    )
    .groupBy(
        "period_date",
        "_commodity_key"
    )
    .count()
    .filter(F.col("count") > 1)
)

duplicate_count = duplicate_keys.count()

if duplicate_count > 0:

    raise ValueError(
        f"Silver contains {duplicate_count} "
        "duplicate commodity-month keys."
    )

print("Silver validation successful.")

print("Silver records:", silver_count)

# COMMAND ----------

# Cell 4 — Prepare Silver data for Gold

gold_input_df = (
    silver_df

    .withColumn(
        "price",
        F.when(
            F.isnan("price"),
            F.lit(None).cast("double")
        ).otherwise(F.col("price"))
    )

    .withColumn(
        "price_status",
        F.when(
            F.col("price").isNull(),
            F.lit("MISSING_PRICE")
        ).otherwise(
            F.lit("AVAILABLE")
        )
    )

    .withColumn(
        "year",
        F.year("period_date")
    )

    .withColumn(
        "month",
        F.month("period_date")
    )
)

display(gold_input_df.limit(10))

# COMMAND ----------

# Cell 5 — Previous available price window

previous_price_window = (
    Window

    .partitionBy("commodity")

    .orderBy("period_date")

    .rowsBetween(
        Window.unboundedPreceding,
        -1
    )
)

print("Previous-price window created.")

# COMMAND ----------

# Cell 6 — Calculate previous available price

monthly_gold_df = (
    gold_input_df

    .withColumn(
        "previous_price",

        F.last(
            F.when(
                F.col("price").isNotNull(),
                F.col("price")
            ),
            ignorenulls=True
        ).over(previous_price_window)
    )

    .withColumn(
    "previous_period_date",

    F.last(
        F.when(
            F.col("price").isNotNull(),
            F.col("period_date")
        ),
        ignorenulls=True
    ).over(previous_price_window)
)
)

display(
    monthly_gold_df.select(
        "commodity",
        "period_date",
        "price",
        "previous_price"
    ).orderBy(
        "commodity",
        "period_date"
    )
)

# COMMAND ----------

# Cell 7 — Calculate absolute price change

monthly_gold_df = (
    monthly_gold_df

    .withColumn(
        "price_change",

        F.when(
            F.col("price").isNotNull()
            & F.col("previous_price").isNotNull(),

            F.col("price") - F.col("previous_price")

        ).otherwise(
            F.lit(None).cast("double")
        )
    )
)

display(
    monthly_gold_df.select(
        "commodity",
        "period_date",
        "price",
        "previous_price",
        "price_change"
    ).orderBy(
        "commodity",
        "period_date"
    )
)

# COMMAND ----------

# Cell 8 — Calculate price change percentage

monthly_gold_df = (
    monthly_gold_df

    .withColumn(
        "price_change_pct",

        F.when(
            F.col("price").isNotNull()
            & F.col("previous_price").isNotNull()
            & (F.col("previous_price") != 0),

            F.round(
                (
                    (
                        F.col("price")
                        - F.col("previous_price")
                    )
                    / F.col("previous_price")
                ) * 100,

                4
            )

        ).otherwise(
            F.lit(None).cast("double")
        )
    )
)

display(
    monthly_gold_df.select(
        "commodity",
        "period_date",
        "price",
        "previous_price",
        "price_change",
        "price_change_pct"
    ).orderBy(
        "commodity",
        "period_date"
    )
)

# COMMAND ----------

# Cell 9 — Classify monthly price movement

monthly_gold_df = (
    monthly_gold_df

    .withColumn(
        "price_movement",

        F.when(
            F.col("price").isNull(),
            F.lit("MISSING_CURRENT_PRICE")
        )

        .when(
            F.col("previous_price").isNull(),
            F.lit("NO_PREVIOUS_PRICE")
        )

        .when(
            F.col("price_change") > 0,
            F.lit("INCREASE")
        )

        .when(
            F.col("price_change") < 0,
            F.lit("DECREASE")
        )

        .otherwise(
            F.lit("NO_CHANGE")
        )
    )
)

display(
    monthly_gold_df.select(
        "commodity",
        "period_date",
        "price",
        "previous_price",
        "price_change",
        "price_change_pct",
        "price_movement"
    ).orderBy(
        "commodity",
        "period_date"
    )
)

# COMMAND ----------

# Cell 10 — Select final monthly Gold columns

monthly_gold_df = (
    monthly_gold_df

    .select(
        "period",
        "period_date",
        "previous_period_date",
        "year",
        "month",
        "commodity",
        "price",
        "previous_price",
        "price_change",
        "price_change_pct",
        "price_movement",
        "price_status",
        "_source_file",
        "_source_file_path",
        "_batch_id",
        "_ingested_at",
        F.current_timestamp().alias(
            "_gold_processed_at"
        )
    )
)

print(
    "Monthly Gold records:",
    monthly_gold_df.count()
)

monthly_gold_df.printSchema()

display(
    monthly_gold_df.limit(20)
)

# COMMAND ----------

# Cell 11 — Annual commodity aggregation

annual_gold_df = (
    gold_input_df

    .groupBy(
        "year",
        "commodity"
    )

    .agg(

        # Total monthly observations, including missing prices
        F.count("*").alias(
            "total_observations"
        ),

        # Counts only non-NULL prices
        F.count("price").alias(
            "observation_count"
        ),

        # Missing price observations
        F.sum(
            F.when(
                F.col("price").isNull(),
                1
            ).otherwise(0)
        ).alias(
            "missing_price_observations"
        ),

        # Average available price
        F.avg("price").alias(
            "average_price"
        ),

        # Minimum available price
        F.min("price").alias(
            "minimum_price"
        ),

        # Maximum available price
        F.max("price").alias(
            "maximum_price"
        ),

        # Standard deviation of available prices
        F.stddev("price").alias(
            "price_stddev"
        ),

        # First and last observation dates
        F.min("period_date").alias(
            "first_observation"
        ),

        F.max("period_date").alias(
            "last_observation"
        )
    )
)

display(annual_gold_df.limit(20))

# COMMAND ----------

# Cell 12 — Calculate annual price coverage

annual_gold_df = (
    annual_gold_df

    .withColumn(
        "price_coverage_pct",

        F.round(
            F.when(
                F.col("total_observations") > 0,

                (
                    F.col("observation_count")
                    / F.col("total_observations")
                ) * 100
            ),

            2
        )
    )
)

display(
    annual_gold_df.select(
        "year",
        "commodity",
        "total_observations",
        "observation_count",
        "missing_price_observations",
        "price_coverage_pct"
    ).orderBy(
        "commodity",
        "year"
    )
)

# COMMAND ----------

# Cell 13 — Select final annual columns

annual_gold_df = (
    annual_gold_df

    .select(
        "year",
        "commodity",
        "total_observations",
        "observation_count",
        "missing_price_observations",
        "price_coverage_pct",
        "average_price",
        "minimum_price",
        "maximum_price",
        "price_stddev",
        "first_observation",
        "last_observation",
        F.current_timestamp().alias(
            "_gold_processed_at"
        )
    )
)

print(
    "Annual Gold records:",
    annual_gold_df.count()
)

annual_gold_df.printSchema()

display(
    annual_gold_df.orderBy(
        "commodity",
        "year"
    )
)

# COMMAND ----------

# Cell 14 — Save monthly Gold Delta table

# GOLD_MONTHLY_TABLE = (
#     "workspace.default.session36_commodity_gold_monthly"
# )

# (
#     monthly_gold_df.write

#     .format("delta")

#     .mode("overwrite")

#     .option(
#         "overwriteSchema",
#         "true"
#     )

#     .saveAsTable(GOLD_MONTHLY_TABLE)
# )

# print("Monthly Gold table created successfully.")

# print("Target:", GOLD_MONTHLY_TABLE)

# COMMAND ----------

# Cell 14 — Validate source keys before MERGE

def validate_unique_keys(
    df,
    key_columns,
    dataset_name
):

    duplicate_keys = (
        df

        .groupBy(*key_columns)

        .count()

        .filter(
            F.col("count") > 1
        )
    )

    duplicate_count = duplicate_keys.count()

    if duplicate_count > 0:

        print(
            f"Duplicate keys detected in {dataset_name}"
        )

        display(duplicate_keys.limit(20))

        raise ValueError(
            f"{dataset_name} has "
            f"{duplicate_count} duplicate key groups."
        )

    print(
        f"{dataset_name}: Key validation successful."
    )

# COMMAND ----------

# Cell 15 — Reusable Delta MERGE function

def merge_into_delta(
    source_df,
    target_table,
    merge_condition,
    key_columns,
    dataset_name
):

    # Validate source business keys

    validate_unique_keys(
        source_df,
        key_columns,
        dataset_name
    )

    # Create table on first execution

    if not spark.catalog.tableExists(target_table):

        print(
            f"{target_table} does not exist."
        )

        (
            source_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

        print(
            f"{dataset_name} table initialized."
        )

    else:

        # Check that source and target schemas match

        target_columns = set(
            spark.table(target_table).columns
        )

        source_columns = set(
            source_df.columns
        )

        if target_columns != source_columns:

            raise ValueError(
                f"Schema mismatch for {target_table}. "
                "Review the source and target schemas "
                "before running MERGE."
            )

        # Perform MERGE

        delta_target = DeltaTable.forName(
            spark,
            target_table
        )

        (
            delta_target.alias("target")

            .merge(
                source_df.alias("source"),
                merge_condition
            )

            .whenMatchedUpdateAll()

            .whenNotMatchedInsertAll()

            .execute()
        )

        print(
            f"{dataset_name} MERGE completed."
        )

# COMMAND ----------

# GOLD_MONTHLY_TABLE = "workspace.default.session36_commodity_gold_monthly"

# target_df = spark.table(GOLD_MONTHLY_TABLE)

# source_columns = set(monthly_gold_df.columns)
# target_columns = set(target_df.columns)

# print("SOURCE DATAFRAME SCHEMA:")
# monthly_gold_df.printSchema()

# print("\nTARGET DELTA TABLE SCHEMA:")
# target_df.printSchema()

# print("\nColumns missing from source:")
# print(sorted(target_columns - source_columns))

# print("\nExtra columns in source:")
# print(sorted(source_columns - target_columns))

# COMMAND ----------

# spark.sql("""
#     ALTER TABLE workspace.default.session36_commodity_gold_monthly
#     ADD COLUMNS (
#         previous_period_date DATE
#     )
# """)

# print("Monthly Gold table schema updated successfully.")

# COMMAND ----------

# Cell 16 — MERGE monthly Gold table

GOLD_MONTHLY_TABLE = (
    "workspace.default.session36_commodity_gold_monthly"
)

merge_into_delta(

    source_df=monthly_gold_df,

    target_table=GOLD_MONTHLY_TABLE,

    merge_condition=(
        "target.period_date = source.period_date "
        "AND target.commodity = source.commodity"
    ),

    key_columns=[
        "period_date",
        "commodity"
    ],

    dataset_name="Monthly Gold"
)

print("Monthly Gold upsert successful.")

# COMMAND ----------

# Cell 15 — Save annual Gold Delta table

# GOLD_ANNUAL_TABLE = (
#     "workspace.default.session36_commodity_gold_annual"
# )

# (
#     annual_gold_df.write

#     .format("delta")

#     .mode("overwrite")

#     .option(
#         "overwriteSchema",
#         "true"
#     )

#     .saveAsTable(GOLD_ANNUAL_TABLE)
# )

# print("Annual Gold table created successfully.")

# print("Target:", GOLD_ANNUAL_TABLE)

# COMMAND ----------

# Cell 17 — MERGE annual Gold table

GOLD_ANNUAL_TABLE = (
    "workspace.default.session36_commodity_gold_annual"
)

merge_into_delta(

    source_df=annual_gold_df,

    target_table=GOLD_ANNUAL_TABLE,

    merge_condition=(
        "target.year = source.year "
        "AND target.commodity = source.commodity"
    ),

    key_columns=[
        "year",
        "commodity"
    ],

    dataset_name="Annual Gold"
)

print("Annual Gold upsert successful.")

# COMMAND ----------

# Cell 18 — Monthly Gold verification

monthly_result_df = spark.table(
    GOLD_MONTHLY_TABLE
)

print(
    "Monthly Gold record count:",
    monthly_result_df.count()
)

display(
    monthly_result_df.limit(10)
)

# COMMAND ----------

# Cell 19 — Annual Gold verification

annual_result_df = spark.table(
    GOLD_ANNUAL_TABLE
)

print(
    "Annual Gold record count:",
    annual_result_df.count()
)

display(
    annual_result_df.limit(10)
)

# COMMAND ----------

# Cell 16 — Read Gold Delta tables

monthly_table_df = spark.table(
    GOLD_MONTHLY_TABLE
)

annual_table_df = spark.table(
    GOLD_ANNUAL_TABLE
)

print(
    "Monthly Gold records:",
    monthly_table_df.count()
)

print(
    "Annual Gold records:",
    annual_table_df.count()
)

display(monthly_table_df.limit(10))

display(annual_table_df.limit(10))

# COMMAND ----------

# Cell 18 — Monthly key uniqueness

monthly_duplicates = (
    monthly_table_df

    .groupBy(
        "period_date",
        "commodity"
    )

    .count()

    .filter(
        F.col("count") > 1
    )
)

display(monthly_duplicates)

monthly_duplicate_count = (
    monthly_duplicates.count()
)

if monthly_duplicate_count > 0:

    raise ValueError(
        "Duplicate keys detected in monthly Gold."
    )

print("Monthly Gold keys are unique.")

# COMMAND ----------

# Cell 19 — Annual reconciliation

silver_count = spark.table(
    SILVER_TABLE
).count()

annual_observation_total = (
    annual_table_df

    .agg(
        F.sum("total_observations")
    )

    .first()[0]
)

print(
    "Silver total records:",
    silver_count
)

print(
    "Annual total observations:",
    annual_observation_total
)

if silver_count != annual_observation_total:

    raise ValueError(
        "Annual observation reconciliation failed."
    )

print("Annual reconciliation successful.")

# COMMAND ----------

# Cell 20 — Validate annual observation counts

annual_validation_df = (
    annual_table_df

    .withColumn(
        "calculated_total",

        F.col("observation_count")
        + F.col("missing_price_observations")
    )

    .withColumn(
        "count_difference",

        F.col("total_observations")
        - F.col("calculated_total")
    )
)

display(annual_validation_df)

annual_failures = (
    annual_validation_df
    .filter(F.col("count_difference") != 0)
    .count()
)

if annual_failures > 0:

    raise ValueError(
        "Annual price observation reconciliation failed."
    )

print("Annual price counts validated.")

# COMMAND ----------

# Cell 21 — Recalculate monthly price changes

monthly_validation_df = (
    monthly_table_df

    .withColumn(
        "expected_price_change",

        F.when(
            F.col("price").isNotNull()
            & F.col("previous_price").isNotNull(),

            F.col("price") - F.col("previous_price")
        )
    )

    .withColumn(
        "change_difference",

        F.abs(
            F.col("price_change")
            - F.col("expected_price_change")
        )
    )
)

display(
    monthly_validation_df.select(
        "commodity",
        "period_date",
        "price",
        "previous_price",
        "price_change",
        "expected_price_change",
        "change_difference"
    ).limit(20)
)

# COMMAND ----------

# Cell 22 — Inspect monthly Gold execution plan

monthly_table_df.explain("formatted")

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC --Step 30 — Inspect the annual SQL execution plan
# MAGIC
# MAGIC EXPLAIN FORMATTED
# MAGIC
# MAGIC SELECT
# MAGIC     year,
# MAGIC     commodity,
# MAGIC     AVG(price) AS average_price,
# MAGIC     MIN(price) AS minimum_price,
# MAGIC     MAX(price) AS maximum_price
# MAGIC
# MAGIC FROM workspace.default.session36_commodity_silver
# MAGIC
# MAGIC GROUP BY
# MAGIC     year(period_date),
# MAGIC     commodity;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 31 — Inspect Gold table details
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_gold_monthly;
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_gold_annual;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 32 — Inspect Gold Delta history
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.default.session36_commodity_gold_monthly;
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.default.session36_commodity_gold_annual;

# COMMAND ----------

# Cell 23 — Prepare incremental MERGE practice

SILVER_TABLE = (
    "workspace.default.session36_commodity_silver"
)

MERGE_PRACTICE_TABLE = (
    "workspace.default.session40_incremental_merge_practice"
)

merge_source_full_df = spark.table(SILVER_TABLE)

# Get distinct observation dates in chronological order

period_dates = [
    row["period_date"]

    for row in (
        merge_source_full_df
        .select("period_date")
        .distinct()
        .orderBy("period_date")
        .collect()
    )
]

if len(period_dates) < 2:

    raise ValueError(
        "Not enough observation dates for the "
        "incremental MERGE demonstration."
    )

# Split the data approximately in half

split_index = len(period_dates) // 2

cutoff_date = period_dates[split_index]

initial_batch_df = (
    merge_source_full_df
    .filter(F.col("period_date") < F.lit(cutoff_date))
)

incremental_new_df = (
    merge_source_full_df
    .filter(F.col("period_date") >= F.lit(cutoff_date))
)

print("Cutoff date:", cutoff_date)

print(
    "Initial batch records:",
    initial_batch_df.count()
)

print(
    "Incremental new records:",
    incremental_new_df.count()
)

# COMMAND ----------

# Cell 24 — Create initial MERGE target

(
    initial_batch_df.write

    .format("delta")

    .mode("overwrite")

    .option("overwriteSchema", "true")

    .saveAsTable(MERGE_PRACTICE_TABLE)
)

print("Initial MERGE practice table created.")

print(
    "Target count:",
    spark.table(MERGE_PRACTICE_TABLE).count()
)

# COMMAND ----------

# Cell 25 — Prepare incremental source batch

INCREMENTAL_BATCH_ID = (
    "session40_incremental_batch_2"
)

# New records

new_records_df = (
    incremental_new_df

    .withColumn(
        "_batch_id",
        F.lit(INCREMENTAL_BATCH_ID)
    )

    .withColumn(
        "_ingested_at",
        F.current_timestamp()
    )
)

# Select one existing record for update demonstration

update_record_df = (
    initial_batch_df

    .orderBy(
        "period_date",
        "commodity"
    )

    .limit(1)

    .withColumn(
        "_batch_id",
        F.lit(INCREMENTAL_BATCH_ID)
    )

    .withColumn(
        "_ingested_at",
        F.current_timestamp()
    )
)

# Combine new and updated records

incremental_batch_df = (
    new_records_df
    .unionByName(update_record_df)
)

print(
    "New records:",
    new_records_df.count()
)

print(
    "Update demonstration records:",
    update_record_df.count()
)

print(
    "Total incremental batch:",
    incremental_batch_df.count()
)

display(
    incremental_batch_df.limit(10)
)

# COMMAND ----------

# Cell 26 — Incremental MERGE

from delta.tables import DeltaTable

merge_target = DeltaTable.forName(
    spark,
    MERGE_PRACTICE_TABLE
)

(
    merge_target.alias("target")

    .merge(
        incremental_batch_df.alias("source"),

        """
        target.period_date = source.period_date
        AND lower(target.commodity)
            = lower(source.commodity)
        """
    )

    .whenMatchedUpdateAll()

    .whenNotMatchedInsertAll()

    .execute()
)

print("Incremental MERGE completed successfully.")

# COMMAND ----------

# Cell 27 — Verify incremental MERGE

merge_result_df = spark.table(
    MERGE_PRACTICE_TABLE
)

expected_count = merge_source_full_df.count()

actual_count = merge_result_df.count()

print("Expected records:", expected_count)

print("Merged records:", actual_count)

if expected_count != actual_count:

    raise ValueError(
        "Incremental MERGE count validation failed."
    )

print("Incremental MERGE validation successful.")

# COMMAND ----------

# Cell 28 — Verify matched record update

updated_key = (
    update_record_df
    .select(
        "period_date",
        "commodity"
    )
    .first()
)

updated_record = (
    merge_result_df

    .filter(
        (F.col("period_date") == updated_key["period_date"])
        & (
            F.lower("commodity")
            == updated_key["commodity"].lower()
        )
    )

    .select(
        "period_date",
        "commodity",
        "price",
        "_batch_id",
        "_ingested_at"
    )
)

display(updated_record)

# COMMAND ----------

# Cell 29 — Verify repeated MERGE

count_after_rerun = (
    spark.table(MERGE_PRACTICE_TABLE).count()
)

print("Count after MERGE rerun:", count_after_rerun)

print("Expected count:", expected_count)

assert count_after_rerun == expected_count

print(
    "Idempotency test passed. "
    "Repeated MERGE did not create additional records."
)

# COMMAND ----------

