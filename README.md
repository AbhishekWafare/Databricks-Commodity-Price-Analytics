# End-to-End Commodity Price Analytics Pipeline
### Databricks | PySpark | Delta Lake | Lakeflow Jobs | SQL

## 1. Project Overview

This project implements an end-to-end Data Engineering pipeline
using Azure Databricks, PySpark, Delta Lake, and Lakeflow Jobs.

The pipeline processes historical commodity-price data sourced
from the World Bank Commodity Markets dataset.

It follows the Medallion Architecture to ingest, standardize,
validate, and transform historical commodity-price observations
into analytics-ready datasets.

The pipeline is organized into three layers:

1. **Bronze:** Stores source observations with ingestion metadata and minimal transformation.
2. **Silver:** Standardizes source fields, applies validation rules, preserves valid missing-price observations, and isolates rejected records.
3. **Gold:** Produces monthly price-change metrics and annual price summaries for each commodity.

The final solution includes:

- Bronze, Silver, and Gold Delta tables.
- Data-quality validation and quarantine handling.
- Monthly commodity-price analytics.
- Annual commodity-price aggregations.
- Delta MERGE-based upserts.
- Lakeflow Jobs orchestration.
- End-to-end validation and reconciliation.


## 2. Business Problem

Historical commodity-price datasets contain observations
for multiple commodities over different periods.

Raw data may contain:

- Missing prices.
- Inconsistent commodity labels.
- Duplicate commodity-month records.
- Invalid observation dates.
- Different commodity measurement units.

Business users need standardized and reliable datasets
for historical price analysis and reporting.

The objective is to build a reliable data pipeline that
preserves source data, validates records, and produces
business-ready analytical tables.

## 3. Data Source

Source: World Bank Commodity Markets (Pink Sheet)

Dataset: Historical Monthly Commodity Prices

Official source:
https://www.worldbank.org/en/research/commodity-markets

The project uses an existing long-format Parquet dataset
prepared in an earlier PySpark transformation project.

Source schema:

| Column | Data Type |
|---|---|
| period | STRING |
| period_date | DATE |
| commodity | STRING |
| price | DOUBLE |

The source dataset is stored in a Unity Catalog Volume
before Databricks ingestion.

The Parquet source files are not included in this Git repository.
Refer to `data/README.md` for source and setup instructions.

Review the World Bank's current dataset terms and attribution
requirements before redistributing source data.

This is an independent learning project and is not affiliated
with or endorsed by the World Bank Group.

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Azure Databricks | Data Engineering platform |
| PySpark | Data processing |
| Parquet | Source file format |
| Delta Lake | Reliable table storage |
| Unity Catalog | Data governance |
| Unity Catalog Volumes | Source file storage |
| Databricks SQL | Analytics and validation |
| Lakeflow Jobs | Workflow orchestration |
| Delta MERGE | Insert and update operations |
| Python | Pipeline implementation |

## 5. Architecture

The pipeline follows Medallion Architecture.

```mermaid
flowchart TD
    A["World Bank Commodity Data"]
    B["Long-format Parquet Dataset"]
    C["Unity Catalog Volume"]
    D["Bronze Delta"]
    E["Silver Transformation"]
    Q["Quarantine Delta"]
    F["Silver Delta"]
    G["Gold Monthly"]
    H["Gold Annual"]
    I["Validation Results"]
    J["Databricks SQL Analytics"]

    A --> B --> C --> D --> E
    E --> Q
    E --> F
    F --> G
    F --> H
    D --> I
    F --> I
    Q --> I
    G --> I
    H --> I
    G --> J
    H --> J

```



## Architecture

```mermaid
flowchart TD
    A[Long-format Parquet source] --> B[Bronze ingestion]
    B --> C[Silver standardization and validation]
    C --> D[Silver table]
    C --> E[Quarantine table]
    D --> F[Monthly Gold aggregation]
    D --> G[Annual Gold aggregation]
    B --> H[End-to-end validation]
    D --> H
    E --> H
    F --> H
    G --> H
```

## Data Pipeline

### Bronze Layer

The Bronze layer stores source observations with minimal transformation. It also captures metadata to support traceability and batch-level auditing.

**Additional metadata columns:**

- `_source_file`
- `_source_file_path`
- `_ingested_at`
- `_batch_id`

**Target table:**

```text
workspace.default.session36_commodity_bronze
```

### Silver Layer

The Silver layer standardizes and validates the Bronze records.

**Operations include:**

- Trimming whitespace from commodity and period labels.
- Normalizing multiple consecutive spaces.
- Converting `NaN` prices to `NULL`.
- Detecting invalid observation dates.
- Detecting missing period labels and commodity names.
- Detecting duplicate monthly business keys.
- Preserving missing historical prices as `NULL` and assigning a price status.

**Target table:**

```text
workspace.default.session36_commodity_silver
```

Rejected records are stored separately in:

```text
workspace.default.session36_commodity_quarantine
```

### Gold Layer

The Gold layer creates analytical tables from the Silver data. Monthly and annual calculations are performed separately for each commodity.

#### Monthly analytics

**Target table:**

```text
workspace.default.session36_commodity_gold_monthly
```

**Metrics include:**

- Current price.
- Previous available price.
- Absolute price change.
- Percentage price change.
- Price movement classification.

#### Annual analytics

**Target table:**

```text
workspace.default.session36_commodity_gold_annual
```

**Metrics include:**

- Average price.
- Minimum price.
- Maximum price.
- Valid observations.
- Missing observations.
- Price coverage percentage.

## Data Quality

The pipeline applies validation and standardization rules to protect downstream analytics. The detailed rule definitions, business keys, missing-value policy, and reconciliation formulas are documented in [`documentation/data_quality_rules.md`](documentation/data_quality_rules.md).

Key policies include:

- Invalid dates, missing period labels, and missing commodity names are quarantined.
- Duplicate monthly-key groups are quarantined in full.
- `NaN` prices are normalized to `NULL`.
- Missing historical prices are retained in Silver and classified as `MISSING_PRICE`; they are not automatically treated as bad records.
- Negative prices are retained for investigation rather than automatically rejected.
- Monthly and annual Gold business keys are validated for uniqueness.

The pipeline checks the following record reconciliation:

```text
Bronze Records = Silver Records + Quarantine Records
```

Annual observation counts are also reconciled against the Silver record count:

```text
SUM(Annual Observations) = Silver Records
```

## Lakeflow Job Orchestration

**Job name:**

```text
Session40_Commodity_Analytics_Pipeline
```

**Tasks:**

1. `bronze_ingestion`
2. `silver_transformation`
3. `gold_aggregation`
4. `data_validation`

**Execution dependencies:**

```text
Bronze -> Silver -> Gold -> Validation
```

The Bronze task receives a batch ID through a notebook parameter populated with the job run ID.

## Incremental Processing and MERGE

The Gold tables use Delta Lake `MERGE` operations to update matched keys and insert new keys.

**Monthly merge key:**

```text
period_date + commodity
```

**Annual merge key:**

```text
year + commodity
```

A separate practice table demonstrates a controlled two-batch `MERGE` scenario.

### Current implementation note

The primary workflow currently uses:

- Full-snapshot overwrite for Bronze ingestion.
- A full rebuild of Silver.
- Gold `MERGE` operations over the recalculated Silver-derived datasets.

This is a **batch-orchestrated pipeline with MERGE-based upserts**. It is not yet a fully incremental end-to-end ingestion system.

A future production extension could use Auto Loader with checkpoints to ingest only new files and process only affected records.

## Validation and Testing

Validation covers:

- Source-to-Bronze record reconciliation.
- Bronze-to-Silver and Quarantine record reconciliation.
- Mandatory-field validation.
- Monthly and annual business-key uniqueness.
- Missing-price preservation.
- Ingestion metadata completeness.
- Monthly price-change calculation accuracy.
- Annual aggregation accuracy.
- Annual price-coverage validation.
- `MERGE` uniqueness and repeat-execution tests.
- Lakeflow workflow execution checks.

Validation results are stored in:

```text
workspace.default.session41_validation_results
```

### Recorded validation results

| Metric | Result |
|---|---:|
| Bronze records | 56,871 |
| Silver records | 56,871 |
| Quarantine records | 0 |
| Monthly Gold records | 56,871 |
| Annual Gold records | 4,757 |
| Tests passed | 14 |
| Tests failed | 0 |

These are the results supplied for the current project run. Update this table after subsequent executions if the measured results change.

## Repository Structure

```text
Databricks-Commodity-Price-Analytics/
│
├── README.md
├── architecture/
├── notebooks/
├── documentation/
│   └── data_quality_rules.md
├── screenshots/
├── data/
└── .gitignore
```

See the files in `documentation/` for detailed data-quality rules and other project documentation.

## Setup and Execution

1. Create or open a Databricks workspace.
2. Ensure the required Unity Catalog catalog and schema exist.
3. Create or use the `session24_files` Volume.
4. Upload the long-format Parquet dataset to the following Volume path:

   ```text
   /Volumes/workspace/default/session24_files/commodity_project/landing/commodity_prices_long_parquet
   ```

5. Run the Bronze ingestion notebook.
6. Run the Silver transformation notebook.
7. Run the Gold aggregation notebook.
8. Configure and run the `Session40_Commodity_Analytics_Pipeline` Lakeflow Job.
9. Run the end-to-end validation notebook.
10. Inspect the validation results in `workspace.default.session41_validation_results`.

All table references use the `workspace.default` Unity Catalog namespace.

## Future Improvements

- Implement incremental Bronze ingestion with Auto Loader.
- Process only new or changed records in Silver.
- Recalculate only affected Gold partitions or keys.
- Add automated alerts for failed data-quality checks.
- Add a reporting dashboard.
- Introduce environment-specific configuration.
- Add automated deployment and version control.

## Author

**Abhishek Wafare**  
Data Engineering Portfolio Project

**Technologies:** PySpark | SQL | Databricks | Delta Lake | Lakeflow Jobs

