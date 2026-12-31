data_quality_rules.md
-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

Validation rule					Layer	Action
Valid observation period		Silver	Quarantine invalid date
Period label must exist			Silver	Quarantine missing label
Commodity name must exist		Silver	Quarantine missing name
Trim whitespace					Silver	Standardize
Normalize multiple spaces		Silver	Standardize
Convert NaN price to NULL		Silver	Normalize
Missing historical price		Silver	Preserve and mark
Duplicate commodity-month key	Silver	Quarantine all records in duplicate group
Negative price					Silver	Retain for investigation
Monthly key uniqueness			Gold	Validate
Annual key uniqueness			Gold	Validate
Annual observation counts		Gold	Reconcile

-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Add these business rules:

Monthly business key: 
period_date + commodity

Annual business key:
year + commodity

-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Record reconciliation:
Bronze = Silver + Quarantine

Annual observation reconciliation:
sum( Annual Observations ) = Silver Records

Percentage price change:
([{Current Price - Previous Available Price} ] / [ {Previous Available Price} ] )* 100

-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Missing-value policy: A missing historical price is not automatically a bad record. It is retained as NULL in Silver, classified as MISSING_PRICE, and excluded from numerical price calculations.