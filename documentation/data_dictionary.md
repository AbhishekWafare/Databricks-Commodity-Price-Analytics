data_dictionary.md
-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
Documentation for tables.

5.1 Bronze table:
workspace.default.session36_commodity_bronze

Column				Data type	Description
period				STRING		Source period label
period_date			DATE		Observation date
commodity			STRING		Commodity name
price				DOUBLE		Historical commodity price
_source_file		STRING		Original file name
_source_file_path	STRING		Source file path
_ingested_at		TIMESTAMP	Ingestion timestamp
_batch_id			STRING		Ingestion batch identifier


5.2 Silver table:
workspace.default.session36_commodity_silver

Column					Data type	Description
period					STRING		Standardized period label
period_date				DATE		Valid observation date
commodity				STRING		Standardized commodity name
price					DOUBLE		Price, including NULL where unavailable
_source_file			STRING		Source file name
_source_file_path		STRING		Source file location
_ingested_at			TIMESTAMP	Bronze ingestion time
_batch_id				STRING		Source batch identifier
price_status			STRING		AVAILABLE or MISSING_PRICE
_silver_processed_at	TIMESTAMP	Silver processing timestamp


5.3 Quarantine table:
workspace.default.session36_commodity_quarantine

Column							Description
Original business columns		Original observation information
Original ingestion metadata		Source traceability
price_status					Price availability
quarantine_reason				Why the record was rejected
duplicate_count					Number of records in the duplicate group
_quarantined_at					Quarantine timestamp


5.4 Monthly Gold table:
workspace.default.session36_commodity_gold_monthly

Column				Description
period				Original period label
period_date			Observation date
year				Calendar year
month				Month number
commodity			Commodity name
price				Current available price
previous_price		Previous available observation
price_change		Absolute price change
price_change_pct	Percentage price change
price_movement		Increase, decrease, or other status
price_status		Price availability
_source_file		Original source file
_source_file_path	Original source path
_batch_id			Ingestion batch
_ingested_at		Ingestion timestamp
_gold_processed_at	Gold processing timestamp


5.5 Annual Gold table:
workspace.default.session36_commodity_gold_annual

Column						Description
year						Calendar year
commodity					Commodity name
total_observations			Total monthly records
observation_count			Valid numeric prices
missing_price_observations	Missing price count
price_coverage_pct			Percentage of available observations
average_price				Annual average
minimum_price				Minimum annual price
maximum_price				Maximum annual price
price_stddev				Annual price standard deviation
first_observation			First observation date
last_observation			Last observation date
_gold_processed_at			Gold processing timestamp


5.6 Validation results table:
workspace.default.session41_validation_results

Column		Description
test_name	Validation check name
status		PASS or FAIL
actual		Actual observed result
expected	Expected result
details		Explanation
checked_at	Validation timestamp

-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------