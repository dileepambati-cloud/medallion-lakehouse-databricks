-- Delta maintenance and time travel on the lakehouse tables.
-- The weekly job (resources/rx_lakehouse_maintenance_job.yml) does the first two
-- automatically; the rest are what you reach for when something goes wrong.

USE CATALOG rx_lakehouse_dev;

-- 1. Compact small files. Silver claims are Z-ordered on the columns gold and
--    analysts filter by, so file skipping works for date / pharmacy lookups.
OPTIMIZE silver.rx_claims ZORDER BY (fill_date, pharmacy_id);
OPTIMIZE gold.daily_rx_spend;

-- 2. Remove files no longer referenced by any version newer than 7 days.
VACUUM silver.rx_claims RETAIN 168 HOURS;
VACUUM silver.rx_claims RETAIN 168 HOURS DRY RUN;      -- list what would be deleted

-- 3. What happened to a table, and when
DESCRIBE HISTORY silver.rx_claims LIMIT 20;
DESCRIBE DETAIL  silver.rx_claims;                      -- numFiles, sizeInBytes, partitionColumns

-- 4. Time travel: yesterday's gold numbers vs today's
SELECT fill_date, net_spend FROM gold.daily_rx_spend TIMESTAMP AS OF current_date() - INTERVAL 1 DAY;
SELECT fill_date, net_spend FROM gold.daily_rx_spend VERSION AS OF 12;

--    what changed between two versions of silver (claims updated by a re-delivery)
SELECT claim_id, claim_status FROM silver.rx_claims
EXCEPT
SELECT claim_id, claim_status FROM silver.rx_claims VERSION AS OF 12;

-- 5. Undo a bad load: roll the table back, then re-run the job
RESTORE TABLE gold.daily_rx_spend TO VERSION AS OF 12;

-- 6. Or let Databricks handle 1 + 2 (Unity Catalog managed tables)
ALTER CATALOG rx_lakehouse_dev ENABLE PREDICTIVE OPTIMIZATION;
