-- Databricks notebook source
-- Step 23 — Explore monthly commodity prices
SELECT
    commodity,
    period_date,
    price,
    previous_price,
    price_change,
    price_change_pct,
    price_movement
FROM workspace.default.session36_commodity_gold_monthly
WHERE commodity = 'Silver'
ORDER BY period_date;

-- COMMAND ----------

-- Step 24 — Find the latest available price for each commodity
WITH ranked_prices AS (

    SELECT
        commodity,
        period_date,
        price,
        price_change,
        price_change_pct,

        ROW_NUMBER() OVER (
            PARTITION BY commodity
            ORDER BY period_date DESC
        ) AS row_num

    FROM workspace.default.session36_commodity_gold_monthly

    WHERE price IS NOT NULL
)

SELECT
    commodity,
    period_date,
    price,
    price_change,
    price_change_pct

FROM ranked_prices

WHERE row_num = 1

ORDER BY commodity;

-- COMMAND ----------

-- Step 25 — Explore annual commodity statistics
SELECT
    year,
    commodity,
    total_observations,
    observation_count,
    missing_price_observations,
    price_coverage_pct,
    average_price,
    minimum_price,
    maximum_price

FROM workspace.default.session36_commodity_gold_annual

WHERE commodity = 'Gold'

ORDER BY year;

-- COMMAND ----------

-- Step 26 — Find commodities with the most missing observations
SELECT
    commodity,

    SUM(total_observations) AS total_observations,

    SUM(observation_count) AS valid_prices,

    SUM(missing_price_observations) AS missing_prices,

    ROUND(
        SUM(observation_count) * 100.0
        / SUM(total_observations),
        2
    ) AS overall_price_coverage_pct

FROM workspace.default.session36_commodity_gold_annual

GROUP BY commodity

ORDER BY overall_price_coverage_pct ASC;

-- COMMAND ----------


-- Step 27 — Find the biggest positive monthly price changes for Gold
SELECT
    commodity,
    period_date,
    price,
    previous_price,
    price_change,
    price_change_pct

FROM workspace.default.session36_commodity_gold_monthly

WHERE commodity = 'Silver'

AND price_change > 0

ORDER BY price_change_pct DESC

LIMIT 10;

-- COMMAND ----------

-- Step 28 — Compare annual commodity statistics
SELECT
    year,
    commodity,
    average_price,
    minimum_price,
    maximum_price,
    observation_count

FROM workspace.default.session36_commodity_gold_annual

WHERE year = (
    SELECT MAX(year)
    FROM workspace.default.session36_commodity_gold_annual
)

ORDER BY commodity;

-- COMMAND ----------

