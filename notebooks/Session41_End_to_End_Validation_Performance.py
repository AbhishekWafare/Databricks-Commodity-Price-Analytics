# Databricks notebook source
# Cell 1 — Configure project tables

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_TABLE = (
    "workspace.default.session36_commodity_bronze"
)

SILVER_TABLE = (
    "workspace.default.session36_commodity_silver"
)

QUARANTINE_TABLE = (
    "workspace.default.session36_commodity_quarantine"
)

GOLD_MONTHLY_TABLE = (
    "workspace.default.session36_commodity_gold_monthly"
)

GOLD_ANNUAL_TABLE = (
    "workspace.default.session36_commodity_gold_annual"
)

VALIDATION_TABLE = (
    "workspace.default.session41_validation_results"
)

print("Project configuration loaded.")

# COMMAND ----------

# Cell 2 — Read project tables

bronze_df = spark.table(BRONZE_TABLE)

silver_df = spark.table(SILVER_TABLE)

quarantine_df = spark.table(QUARANTINE_TABLE)

monthly_gold_df = spark.table(GOLD_MONTHLY_TABLE)

annual_gold_df = spark.table(GOLD_ANNUAL_TABLE)

print("All project tables loaded successfully.")

# COMMAND ----------

# Cell 3 — Table count summary

bronze_count = bronze_df.count()

silver_count = silver_df.count()

quarantine_count = quarantine_df.count()

monthly_count = monthly_gold_df.count()

annual_count = annual_gold_df.count()

counts = [
    ("Bronze", bronze_count),
    ("Silver", silver_count),
    ("Quarantine", quarantine_count),
    ("Gold Monthly", monthly_count),
    ("Gold Annual", annual_count)
]

count_df = spark.createDataFrame(
    counts,
    ["layer", "record_count"]
)

display(count_df)

# COMMAND ----------

# Cell 4 — Validation framework

validation_results = []


def add_check(
    test_name,
    actual,
    expected,
    passed,
    details=""
):

    validation_results.append({

        "test_name": test_name,

        "status": (
            "PASS" if passed else "FAIL"
        ),

        "actual": str(actual),

        "expected": str(expected),

        "details": details
    })


def check_equal(
    test_name,
    actual,
    expected,
    details=""
):

    add_check(
        test_name=test_name,
        actual=actual,
        expected=expected,
        passed=(actual == expected),
        details=details
    )


print("Validation framework initialized.")

# COMMAND ----------

# Cell 5 — Bronze, Silver and Quarantine reconciliation

bronze_count = bronze_df.count()
silver_count = silver_df.count()
quarantine_count = quarantine_df.count()

output_count = silver_count + quarantine_count

check_equal(
    "Bronze to Silver + Quarantine reconciliation",
    bronze_count,
    output_count,
    "All Bronze records must be accounted for."
)

print("Bronze:", bronze_count)
print("Silver:", silver_count)
print("Quarantine:", quarantine_count)
print("Silver + Quarantine:", output_count)

# COMMAND ----------

# Cell 6 — Check mandatory Silver fields

invalid_silver_fields = silver_df.filter(

    F.col("period").isNull()
    | (F.trim("period") == "")

    | F.col("period_date").isNull()

    | F.col("commodity").isNull()
    | (F.trim("commodity") == "")
)

invalid_silver_count = invalid_silver_fields.count()

check_equal(
    "Silver mandatory fields",
    invalid_silver_count,
    0,
    "Period, date and commodity must be present."
)

display(invalid_silver_fields.limit(10))

# COMMAND ----------

# Cell 7 — Validate Silver uniqueness

silver_duplicate_keys = (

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

    .filter(
        F.col("count") > 1
    )
)

silver_duplicate_count = silver_duplicate_keys.count()

check_equal(
    "Silver business-key uniqueness",
    silver_duplicate_count,
    0,
    "One record per commodity and observation month."
)

display(silver_duplicate_keys.limit(10))

# COMMAND ----------

# Cell 8 — Check quarantine reasons

invalid_quarantine_reasons = quarantine_df.filter(

    F.col("quarantine_reason").isNull()

    | (F.trim("quarantine_reason") == "")
)

invalid_reason_count = (
    invalid_quarantine_reasons.count()
)

check_equal(
    "Quarantine reason completeness",
    invalid_reason_count,
    0,
    "Every quarantined record must contain a reason."
)

display(invalid_quarantine_reasons.limit(10))

# COMMAND ----------

# Cell 9 — Check missing-price preservation

bronze_missing_prices = (
    bronze_df

    .filter(
        F.col("price").isNull()
        | F.isnan("price")
    )

    .count()
)

silver_missing_prices = (
    silver_df

    .filter(
        F.col("price").isNull()
        | F.isnan("price")
    )

    .count()
)

quarantine_missing_prices = (
    quarantine_df

    .filter(
        F.col("price").isNull()
        | F.isnan("price")
    )

    .count()
)

output_missing_prices = (
    silver_missing_prices
    + quarantine_missing_prices
)

check_equal(
    "Missing-price preservation",
    bronze_missing_prices,
    output_missing_prices,
    "Missing historical observations must not disappear."
)

print("Bronze missing:", bronze_missing_prices)

print("Silver missing:", silver_missing_prices)

print("Quarantine missing:", quarantine_missing_prices)

# COMMAND ----------

# Cell 10 — Validate price_status

incorrect_price_status = silver_df.filter(

    (
        F.col("price").isNull()
        & (F.col("price_status") != "MISSING_PRICE")
    )

    |

    (
        F.col("price").isNotNull()
        & (F.col("price_status") != "AVAILABLE")
    )
)

incorrect_status_count = (
    incorrect_price_status.count()
)

check_equal(
    "Price status consistency",
    incorrect_status_count,
    0,
    "Missing and available prices must have correct statuses."
)

display(incorrect_price_status.limit(10))

# COMMAND ----------

# Cell 11 — Validate Bronze metadata

invalid_bronze_metadata = bronze_df.filter(

    F.col("_source_file").isNull()

    | F.col("_source_file_path").isNull()

    | F.col("_ingested_at").isNull()

    | F.col("_batch_id").isNull()
)

invalid_metadata_count = (
    invalid_bronze_metadata.count()
)

check_equal(
    "Bronze metadata completeness",
    invalid_metadata_count,
    0,
    "Source file, path, timestamp and batch ID are required."
)

# COMMAND ----------

# Cell 12 — Validate monthly Gold business keys

monthly_duplicate_keys = (

    monthly_gold_df

    .groupBy(
        "period_date",
        "commodity"
    )

    .count()

    .filter(
        F.col("count") > 1
    )
)

monthly_duplicate_count = (
    monthly_duplicate_keys.count()
)

check_equal(
    "Monthly Gold key uniqueness",
    monthly_duplicate_count,
    0,
    "One monthly Gold record per commodity and date."
)

# COMMAND ----------

# Cell 13 — Compare Silver and Monthly Gold

check_equal(
    "Silver versus Monthly Gold count",
    silver_count,
    monthly_gold_df.count(),
    "Monthly Gold must retain every Silver observation."
)

# COMMAND ----------

# Cell 14 — Independently calculate monthly metrics

previous_window = (

    Window

    .partitionBy("commodity")

    .orderBy("period_date")

    .rowsBetween(
        Window.unboundedPreceding,
        -1
    )
)

expected_monthly = (

    silver_df

    .withColumn(
        "expected_previous_price",

        F.last(
            F.when(
                F.col("price").isNotNull(),
                F.col("price")
            ),
            ignorenulls=True
        ).over(previous_window)
    )

    .withColumn(
        "expected_price_change",

        F.when(
            F.col("price").isNotNull()
            & F.col("expected_previous_price").isNotNull(),

            F.col("price")
            - F.col("expected_previous_price")
        )
    )

    .withColumn(
        "expected_price_change_pct",

        F.when(
            F.col("price").isNotNull()
            & F.col("expected_previous_price").isNotNull()
            & (F.col("expected_previous_price") != 0),

            F.round(
                (
                    (
                        F.col("price")
                        - F.col("expected_previous_price")
                    )
                    / F.col("expected_previous_price")
                ) * 100,
                4
            )
        )
    )

    .select(
        "period_date",
        "commodity",
        "expected_previous_price",
        "expected_price_change",
        "expected_price_change_pct"
    )
)

display(expected_monthly.limit(20))

# COMMAND ----------

# Cell 15 — Compare calculated monthly metrics

actual_monthly = (
    monthly_gold_df
    .select(
        "period_date",
        "commodity",
        "previous_price",
        "price_change",
        "price_change_pct"
    )
)

comparison_df = (

    expected_monthly.alias("expected")

    .join(
        actual_monthly.alias("actual"),

        (
            F.col("expected.period_date")
            == F.col("actual.period_date")
        )

        & (
            F.col("expected.commodity")
            == F.col("actual.commodity")
        ),

        "full_outer"
    )
)

def numeric_mismatch(actual, expected, tolerance=1e-8):

    return (

        (actual.isNull() != expected.isNull())

        |

        (
            actual.isNotNull()
            & expected.isNotNull()
            & (F.abs(actual - expected) > tolerance)
        )
    )


monthly_formula_failures = (

    comparison_df

    .filter(

        F.col("expected.period_date").isNull()

        | F.col("actual.period_date").isNull()

        | (
            ~F.col("actual.previous_price").eqNullSafe(
                F.col("expected.expected_previous_price")
            )
        )

        | numeric_mismatch(
            F.col("actual.price_change"),
            F.col("expected.expected_price_change")
        )

        | numeric_mismatch(
            F.col("actual.price_change_pct"),
            F.col("expected.expected_price_change_pct"),
            tolerance=0.0001
        )
    )
)

monthly_formula_failure_count = (
    monthly_formula_failures.count()
)

display(monthly_formula_failures.limit(20))

check_equal(
    "Monthly price calculation accuracy",
    monthly_formula_failure_count,
    0,
    "Previous price, absolute change and percentage change must match independently recalculated values."
)

# COMMAND ----------

# Cell 16 — Validate annual Gold uniqueness

annual_duplicate_keys = (

    annual_gold_df

    .groupBy(
        "year",
        "commodity"
    )

    .count()

    .filter(
        F.col("count") > 1
    )
)

annual_duplicate_count = (
    annual_duplicate_keys.count()
)

check_equal(
    "Annual Gold key uniqueness",
    annual_duplicate_count,
    0,
    "One annual record per commodity and year."
)

# COMMAND ----------

# Cell 17 — Validate annual observations

annual_observation_total = (

    annual_gold_df

    .agg(
        F.sum("total_observations").alias("total")
    )

    .first()["total"]
)

check_equal(
    "Annual observation reconciliation",
    annual_observation_total,
    silver_count,
    "Every Silver record must be assigned to one year and commodity."
)

print("Silver records:", silver_count)

print("Annual observations:", annual_observation_total)

# COMMAND ----------

# Cell 18 — Independently calculate annual statistics

expected_annual = (

    silver_df

    .withColumn(
        "year",
        F.year("period_date")
    )

    .groupBy(
        "year",
        "commodity"
    )

    .agg(

        F.count("*").alias(
            "expected_total_observations"
        ),

        F.count("price").alias(
            "expected_observation_count"
        ),

        F.sum(
            F.when(
                F.col("price").isNull()
                | F.isnan("price"),
                1
            ).otherwise(0)
        ).alias(
            "expected_missing_observations"
        ),

        F.avg("price").alias(
            "expected_average_price"
        ),

        F.min("price").alias(
            "expected_minimum_price"
        ),

        F.max("price").alias(
            "expected_maximum_price"
        )
    )
)

display(expected_annual.limit(20))

# COMMAND ----------

# Cell 19 — Validate annual Gold calculations

annual_comparison = (

    expected_annual.alias("e")

    .join(
        annual_gold_df.alias("a"),

        (
            F.col("e.year") == F.col("a.year")
        )

        & (
            F.col("e.commodity") == F.col("a.commodity")
        ),

        "full_outer"
    )
)

annual_formula_failures = (

    annual_comparison

    .filter(

        F.col("e.year").isNull()

        | F.col("a.year").isNull()

        | (
            F.col("e.expected_total_observations")
            != F.col("a.total_observations")
        )

        | (
            F.col("e.expected_observation_count")
            != F.col("a.observation_count")
        )

        | (
            F.col("e.expected_missing_observations")
            != F.col("a.missing_price_observations")
        )

        | numeric_mismatch(
            F.col("e.expected_average_price"),
            F.col("a.average_price")
        )

        | numeric_mismatch(
            F.col("e.expected_minimum_price"),
            F.col("a.minimum_price")
        )

        | numeric_mismatch(
            F.col("e.expected_maximum_price"),
            F.col("a.maximum_price")
        )
    )
)

annual_formula_failure_count = (
    annual_formula_failures.count()
)

display(annual_formula_failures.limit(20))

check_equal(
    "Annual Gold calculation accuracy",
    annual_formula_failure_count,
    0,
    "Annual counts, averages, minimums and maximums must match independent calculations."
)

# COMMAND ----------

# Cell 20 — Annual coverage validation

expected_annual_coverage = (

    expected_annual

    .withColumn(
        "expected_coverage_pct",

        F.round(
            F.col("expected_observation_count") * 100.0
            / F.col("expected_total_observations"),
            2
        )
    )
)

coverage_comparison = (

    expected_annual_coverage.alias("e")

    .join(
        annual_gold_df.alias("a"),

        (
            F.col("e.year") == F.col("a.year")
        )

        & (
            F.col("e.commodity") == F.col("a.commodity")
        ),

        "inner"
    )
)

coverage_failures = coverage_comparison.filter(

    F.abs(
        F.col("e.expected_coverage_pct")
        - F.col("a.price_coverage_pct")
    ) > 0.01
)

coverage_failure_count = coverage_failures.count()

check_equal(
    "Annual price coverage accuracy",
    coverage_failure_count,
    0,
    "Coverage percentage must match valid observations divided by total observations."
)

# COMMAND ----------

# Cell 21 — Convert validation results into a DataFrame

validation_rows = [

    (
        result["test_name"],
        result["status"],
        result["actual"],
        result["expected"],
        result["details"]
    )

    for result in validation_results
]

validation_report_df = spark.createDataFrame(

    validation_rows,

    [
        "test_name",
        "status",
        "actual",
        "expected",
        "details"
    ]
)

validation_report_df = (
    validation_report_df

    .withColumn(
        "checked_at",
        F.current_timestamp()
    )
)

display(validation_report_df)

# COMMAND ----------

# Cell 22 — Save validation report

(
    validation_report_df.write

    .format("delta")

    .mode("overwrite")

    .option(
        "overwriteSchema",
        "true"
    )

    .saveAsTable(VALIDATION_TABLE)
)

print("Validation report saved successfully.")

print("Target:", VALIDATION_TABLE)

# COMMAND ----------

# Cell 23 — Generate validation summary

validation_summary = (
    validation_report_df

    .groupBy("status")

    .agg(
        F.count("*").alias("total_tests")
    )

)

display(validation_summary)

total_tests = validation_report_df.count()

failed_tests = (
    validation_report_df
    .filter(F.col("status") == "FAIL")
    .count()
)

passed_tests = total_tests - failed_tests

print("Total tests:", total_tests)

print("Passed:", passed_tests)

print("Failed:", failed_tests)

print(
    "Pass percentage:",
    round(
        (passed_tests / total_tests) * 100,
        2
    ) if total_tests else 0
)

# COMMAND ----------

# Cell 24 — Enforce validation success

failed_test_rows = (
    validation_report_df

    .filter(
        F.col("status") == "FAIL"
    )

    .collect()
)

if failed_test_rows:

    failure_names = [
        row["test_name"]
        for row in failed_test_rows
    ]

    raise AssertionError(
        "End-to-end validation failed. "
        f"Failed tests: {failure_names}. "
        f"Review {VALIDATION_TABLE}."
    )

print("ALL END-TO-END VALIDATION TESTS PASSED.")

# COMMAND ----------

# Cell 25 — Read incremental MERGE practice table

MERGE_PRACTICE_TABLE = (
    "workspace.default.session40_incremental_merge_practice"
)

merge_practice_df = spark.table(
    MERGE_PRACTICE_TABLE
)

print(
    "Practice table records:",
    merge_practice_df.count()
)

# COMMAND ----------

# Cell 26 — Check incremental MERGE uniqueness

merge_duplicate_keys = (

    merge_practice_df

    .groupBy(
        "period_date",
        "commodity"
    )

    .count()

    .filter(
        F.col("count") > 1
    )
)

merge_duplicate_count = merge_duplicate_keys.count()

display(merge_duplicate_keys)

check_equal(
    "Incremental MERGE uniqueness",
    merge_duplicate_count,
    0,
    "MERGE must not create duplicate commodity-month records."
)

# COMMAND ----------

# Cell 27 — Compare practice MERGE with Silver

merge_practice_count = merge_practice_df.count()

check_equal(
    "Incremental MERGE record reconciliation",
    merge_practice_count,
    silver_count,
    "Practice MERGE output must match the full Silver dataset."
)

# COMMAND ----------

# Cell 28 — Inspect MERGE batch distribution

display(
    merge_practice_df

    .groupBy("_batch_id")

    .agg(
        F.count("*").alias("record_count")
    )

    .orderBy("_batch_id")
)

# COMMAND ----------

# Cell 29 — Inspect monthly Gold execution plan

monthly_performance_df = (

    spark.table(GOLD_MONTHLY_TABLE)

    .filter(
        F.col("commodity") == "Gold"
    )

    .select(
        "period_date",
        "price",
        "previous_price",
        "price_change",
        "price_change_pct"
    )

    .orderBy("period_date")
)

monthly_performance_df.explain("formatted")

# COMMAND ----------

# Cell 30 — Inspect annual Gold execution plan

annual_performance_df = (

    spark.table(SILVER_TABLE)

    .withColumn(
        "year",
        F.year("period_date")
    )

    .groupBy(
        "year",
        "commodity"
    )

    .agg(
        F.avg("price").alias("average_price"),

        F.min("price").alias("minimum_price"),

        F.max("price").alias("maximum_price")
    )
)

annual_performance_df.explain("formatted")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     commodity,
# MAGIC     period_date,
# MAGIC     price,
# MAGIC     previous_price,
# MAGIC     price_change,
# MAGIC     price_change_pct
# MAGIC FROM workspace.default.session36_commodity_gold_monthly
# MAGIC WHERE commodity = 'Gold'
# MAGIC ORDER BY period_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     year,
# MAGIC     commodity,
# MAGIC     average_price,
# MAGIC     minimum_price,
# MAGIC     maximum_price,
# MAGIC     price_coverage_pct
# MAGIC FROM workspace.default.session36_commodity_gold_annual
# MAGIC WHERE commodity = 'Gold'
# MAGIC ORDER BY year;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_gold_monthly;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_gold_annual;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE
# MAGIC workspace.default.session36_commodity_gold_monthly;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.default.session36_commodity_gold_monthly;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     test_name,
# MAGIC     status,
# MAGIC     actual,
# MAGIC     expected,
# MAGIC     details,
# MAGIC     checked_at
# MAGIC
# MAGIC FROM workspace.default.session41_validation_results
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE
# MAGIC         WHEN status = 'FAIL' THEN 1
# MAGIC         ELSE 2
# MAGIC     END,
# MAGIC     test_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_tests,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'PASS'
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS passed_tests,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'FAIL'
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS failed_tests,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 *
# MAGIC         SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END)
# MAGIC         / COUNT(*),
# MAGIC         2
# MAGIC     ) AS pass_percentage
# MAGIC
# MAGIC FROM workspace.default.session41_validation_results;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.default.session41_validation_results
# MAGIC WHERE status = 'FAIL';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN SUM(
# MAGIC             CASE
# MAGIC                 WHEN status = 'FAIL' THEN 1
# MAGIC                 ELSE 0
# MAGIC             END
# MAGIC         ) = 0
# MAGIC         THEN 'ALL TESTS PASSED'
# MAGIC
# MAGIC         ELSE 'VALIDATION FAILED'
# MAGIC     END AS project_status
# MAGIC
# MAGIC FROM workspace.default.session41_validation_results;

# COMMAND ----------

