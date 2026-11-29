-- =====================================================================
-- Queensland Unclaimed Money — AI/BI Dashboard dataset SQL (24 local
-- metric views), exported verbatim from the published dashboard.
-- 
-- Conventions:
--   * `snapshot_date_param`, `financial_year_param`, `receipt_month_param`
--     are dashboard parameters (unset → NULL → fallback behaviour).
--   * Snapshot-scoped datasets default to the LATEST snapshot via
--     COALESCE(param, (SELECT MAX(snapshot_date) FROM summary_snapshot)).
--   * `client_count` = COUNT(ClientId_ActNo) — legacy Power BI parity.
--   * Fact-table drilldowns join dim_receipt_date (inner join) and
--     therefore exclude the 2 records with invalid receipt dates;
--     snapshot-level Gold summaries reconcile at 2,570,442.
-- Pages: 1 Executive · 2 Geography · 3 Senders · 4 History · 5 Interval
--        drilldown · 6 SA2 monthly per-capita · 7-8 QUT · 9 State report
-- =====================================================================

-- ---------------------------------------------------------------
-- Page 1 — Executive summary
-- ---------------------------------------------------------------

-- exec_kpi · headline KPIs for the selected snapshot
SELECT snapshot_date, total_unclaimed_amount, record_count, client_count, distinct_client_account_count, average_amount, distinct_sender_count, unknown_postcode_record_count, unknown_postcode_client_count, unknown_postcode_sender_count, other_sender_count, unknown_postcode_amount, unknown_postcode_percentage, previous_snapshot_date, previous_total_amount, previous_client_count, amount_change, amount_change_percentage, client_count_change
FROM qld_unclaimed_money.gold.summary_snapshot
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot));

-- amount_interval · records, clients and value per amount band
SELECT Interval_Index, Amount_Interval, client_count, record_count, total_amount
FROM qld_unclaimed_money.gold.summary_by_amount_interval
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
ORDER BY Interval_Index;

-- finyear · yearly and cumulative totals incl. QUT measures
SELECT financial_year, financial_year_sort, yearly_amount, yearly_client_count, cumulative_amount, record_count, qut_yearly_amount, qut_cumulative_amount
FROM qld_unclaimed_money.gold.summary_by_financial_year
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
ORDER BY financial_year_sort;

-- sector · value and share by sender sector
SELECT sector, total_amount, client_count, record_count, distinct_sender_count, amount_percentage, client_percentage
FROM qld_unclaimed_money.gold.summary_by_sector
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
ORDER BY total_amount DESC;

-- snapshot_dates · picker values for the snapshot parameter
SELECT DISTINCT snapshot_date
FROM qld_unclaimed_money.gold.summary_snapshot
ORDER BY snapshot_date DESC;

-- ---------------------------------------------------------------
-- Page 2 — Geography
-- ---------------------------------------------------------------

-- state · value and clients by state (incl. Unknown)
SELECT state, total_amount, client_count, record_count
FROM qld_unclaimed_money.gold.summary_by_state
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
ORDER BY total_amount DESC;

-- postcode_geo · per-postcode breakdown with LGA/SA2 attributes
SELECT Postcode, state, au_state, lga_name, sa2_name, sa2_population, population_reference_year, total_amount, client_count, record_count
FROM qld_unclaimed_money.gold.summary_by_postcode
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
ORDER BY total_amount DESC;

-- lga_agg · LGA-level roll-up from the postcode summary
SELECT lga_code, lga_name, state, SUM(total_amount) AS total_amount, SUM(client_count) AS client_count, SUM(record_count) AS record_count
FROM qld_unclaimed_money.gold.summary_by_postcode
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
  AND lga_name IS NOT NULL
GROUP BY lga_code, lga_name, state
ORDER BY total_amount DESC;

-- geo_quality · mapping-coverage counts (unknown / unmatched / no population)
SELECT
  SUM(CASE WHEN Postcode = 'Unknown' THEN record_count ELSE 0 END) AS unknown_postcode_records,
  SUM(CASE WHEN Postcode <> 'Unknown' AND lga_name IS NULL THEN record_count ELSE 0 END) AS unmatched_lga_records,
  SUM(CASE WHEN Postcode <> 'Unknown' AND sa2_name IS NULL THEN record_count ELSE 0 END) AS unmatched_sa2_records,
  SUM(CASE WHEN Postcode <> 'Unknown' AND (sa2_population IS NULL OR sa2_population = 0) THEN record_count ELSE 0 END) AS no_population_records
FROM qld_unclaimed_money.gold.summary_by_postcode
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot));

-- sa2_top20 · top 20 QLD SA2s by unclaimed money per capita
SELECT sa2_name, state, total_unclaimed_amount, client_count, sa2_population, amount_per_capita, population_reference_year
FROM qld_unclaimed_money.gold.summary_by_sa2
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
  AND state = 'QLD'
  AND population_available = true
  AND sa2_population > 0
  AND amount_per_capita IS NOT NULL
ORDER BY amount_per_capita DESC
LIMIT 20;

-- ---------------------------------------------------------------
-- Page 3 — Senders & sectors
-- ---------------------------------------------------------------

-- sender_top30 · largest 'Others'-sector senders
SELECT sender_name, sector, total_amount, client_count, record_count
FROM qld_unclaimed_money.gold.summary_by_sender
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
  AND sector = 'Others'
ORDER BY total_amount DESC
LIMIT 30;

-- sender_unknown · senders holding the most unknown-postcode money
SELECT sender_name, sector, unknown_postcode_client_count, unknown_postcode_record_count, unknown_postcode_amount, unknown_postcode_percentage
FROM qld_unclaimed_money.gold.summary_by_sender
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
  AND unknown_postcode_record_count > 0
ORDER BY unknown_postcode_client_count DESC;

-- ---------------------------------------------------------------
-- Page 4 — Historical snapshots (unparameterised, all snapshots)
-- ---------------------------------------------------------------

-- snapshot_history · snapshot-over-snapshot deltas
SELECT snapshot_date, total_unclaimed_amount, client_count, record_count, previous_snapshot_date, previous_total_amount, previous_client_count, amount_change, amount_change_percentage, client_count_change
FROM qld_unclaimed_money.gold.summary_snapshot
ORDER BY snapshot_date;

-- sector_history · sector totals across snapshots
SELECT snapshot_date, sector, total_amount, client_count, record_count
FROM qld_unclaimed_money.gold.summary_by_sector
ORDER BY snapshot_date, total_amount DESC;

-- finyear_history · yearly totals across snapshots
SELECT snapshot_date, financial_year, financial_year_sort, yearly_amount, yearly_client_count
FROM qld_unclaimed_money.gold.summary_by_financial_year
ORDER BY snapshot_date, financial_year_sort;

-- ---------------------------------------------------------------
-- Page 5 — Amount-band drilldown (fact table, FY/month parameters)
-- ---------------------------------------------------------------

-- interval_drill · band × FY × month drilldown from the fact table
SELECT ai.Interval_Index, ai.Amount_Interval, COUNT(f.ClientId_ActNo) AS client_count, SUM(f.Amount) AS total_amount
FROM qld_unclaimed_money.gold.fact_unclaimed_money f
JOIN qld_unclaimed_money.gold.dim_amount_interval ai ON f.amount_interval_key = ai.interval_index
JOIN qld_unclaimed_money.gold.dim_receipt_date rd ON f.receipt_date = rd.date
WHERE f.snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
AND (`financial_year_param` IS NULL OR rd.financial_year = `financial_year_param`)
AND (`receipt_month_param` IS NULL OR rd.month_name = `receipt_month_param`)
AND ai.Interval_Index > 0
GROUP BY ai.Interval_Index, ai.Amount_Interval
ORDER BY ai.Interval_Index;

-- receipt_months · picker values for the receipt-month parameter
SELECT DISTINCT month, month_name
FROM qld_unclaimed_money.gold.dim_receipt_date
ORDER BY month;

-- ---------------------------------------------------------------
-- Page 6 — SA2 monthly per-capita seasonality
-- (top 8 QLD SA2s by FY per-capita; zero-filled 12-month spine so
--  months with no receipts still render; defaults to the latest
--  completed financial year relative to the chosen snapshot)
-- ---------------------------------------------------------------

WITH snap AS (SELECT COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot)) AS sd),

fy_dist AS (SELECT DISTINCT financial_year, financial_year_sort FROM qld_unclaimed_money.gold.dim_receipt_date),

chosen_fy AS (SELECT d.financial_year AS fy, MAX(d.financial_year_sort) AS fy_sort FROM fy_dist d WHERE d.financial_year = COALESCE(`financial_year_param`, (SELECT MAX(e.financial_year) FROM fy_dist e WHERE make_date(e.financial_year_sort + 1, 6, 30) < (SELECT sd FROM snap))) GROUP BY d.financial_year),

monthly AS (SELECT g.sa2_name, MAX(g.sa2_population) AS sa2_population, rd.month, SUM(f.Amount) AS monthly_amount FROM qld_unclaimed_money.gold.fact_unclaimed_money f JOIN qld_unclaimed_money.gold.dim_receipt_date rd ON f.receipt_date = rd.date JOIN qld_unclaimed_money.gold.dim_geography g ON f.postcode_key = g.postcode AND f.geography_reference_version = g.geography_reference_version CROSS JOIN chosen_fy c WHERE f.snapshot_date = (SELECT sd FROM snap) AND rd.financial_year = c.fy AND g.state = 'QLD' AND g.sa2_name IS NOT NULL AND g.sa2_population > 0 GROUP BY g.sa2_name, rd.month),

fy_totals AS (SELECT sa2_name, MAX(sa2_population) AS sa2_population, SUM(monthly_amount) AS fy_amount FROM monthly GROUP BY sa2_name),

ranked AS (SELECT sa2_name, sa2_population, fy_amount, RANK() OVER (ORDER BY fy_amount / sa2_population DESC) AS fy_rank FROM fy_totals),

top8 AS (SELECT sa2_name, sa2_population, fy_rank FROM ranked WHERE fy_rank <= 8),

spine AS (SELECT s.i AS fy_month_index, CASE WHEN s.i <= 6 THEN s.i + 6 ELSE s.i - 6 END AS cal_month, c.fy, c.fy_sort, (SELECT sd FROM snap) AS sd FROM (SELECT explode(sequence(1, 12)) AS i) s CROSS JOIN chosen_fy c)

SELECT t.sa2_name, sp.fy AS financial_year, sp.fy_month_index, sp.cal_month AS receipt_month, CASE sp.cal_month WHEN 7 THEN 'Jul' WHEN 8 THEN 'Aug' WHEN 9 THEN 'Sep' WHEN 10 THEN 'Oct' WHEN 11 THEN 'Nov' WHEN 12 THEN 'Dec' WHEN 1 THEN 'Jan' WHEN 2 THEN 'Feb' WHEN 3 THEN 'Mar' WHEN 4 THEN 'Apr' WHEN 5 THEN 'May' WHEN 6 THEN 'Jun' END AS fy_month_label, t.sa2_population, COALESCE(m.monthly_amount, 0) AS monthly_amount, COALESCE(m.monthly_amount, 0) / t.sa2_population AS amount_per_capita, t.fy_rank
FROM top8 t CROSS JOIN spine sp LEFT JOIN monthly m ON m.sa2_name = t.sa2_name AND m.month = sp.cal_month
WHERE make_date(CASE WHEN sp.cal_month >= 7 THEN sp.fy_sort ELSE sp.fy_sort + 1 END, sp.cal_month, 1) <= LEAST(sp.sd, make_date(sp.fy_sort + 1, 6, 30))
ORDER BY t.fy_rank, sp.fy_month_index;

-- ---------------------------------------------------------------
-- Pages 7-8 — Queensland University of Technology cohort
-- ---------------------------------------------------------------

-- qut_kpi · QUT totals (verified: cumulative curve ends exactly here)
SELECT SUM(f.Amount) AS total_amount, COUNT(f.ClientId_ActNo) AS client_count, COUNT(*) AS record_count, COUNT(DISTINCT s.sender_name) AS distinct_sender_count
FROM qld_unclaimed_money.gold.fact_unclaimed_money f
JOIN qld_unclaimed_money.gold.dim_sender s ON f.sender_key = s.sender_key
WHERE f.snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
AND UPPER(s.sender_name) = 'QUEENSLAND UNIVERSITY OF TECHNOLOGY';

-- qut_interval · QUT value by amount band
SELECT ai.Interval_Index, ai.Amount_Interval, COUNT(f.ClientId_ActNo) AS client_count, SUM(f.Amount) AS total_amount
FROM qld_unclaimed_money.gold.fact_unclaimed_money f
JOIN qld_unclaimed_money.gold.dim_sender s ON f.sender_key = s.sender_key
JOIN qld_unclaimed_money.gold.dim_amount_interval ai ON f.amount_interval_key = ai.interval_index
WHERE f.snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
AND UPPER(s.sender_name) = 'QUEENSLAND UNIVERSITY OF TECHNOLOGY'
AND ai.Interval_Index > 0
GROUP BY ai.Interval_Index, ai.Amount_Interval
ORDER BY ai.Interval_Index;

-- qut_finyear · QUT yearly + cumulative from the precomputed summary
SELECT financial_year, financial_year_sort, qut_yearly_amount, qut_cumulative_amount
FROM qld_unclaimed_money.gold.summary_by_financial_year
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
ORDER BY financial_year_sort;

-- ---------------------------------------------------------------
-- Page 9 — State report & unknown-owner diagnostics
-- ---------------------------------------------------------------

-- qld_kpi · Queensland headline figures
SELECT state, total_amount, client_count
FROM qld_unclaimed_money.gold.summary_by_state
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
AND state = 'QLD';

-- state_fy · state totals for a chosen financial year (from the fact
-- table; joins dim_receipt_date, so excludes the 2 invalid-date rows)
SELECT g.state AS state, COUNT(f.ClientId_ActNo) AS client_count, SUM(f.Amount) AS total_amount
FROM qld_unclaimed_money.gold.fact_unclaimed_money f
JOIN qld_unclaimed_money.gold.dim_receipt_date rd ON f.receipt_date = rd.date
JOIN qld_unclaimed_money.gold.dim_geography g ON f.postcode_key = g.postcode AND f.geography_reference_version = g.geography_reference_version
WHERE f.snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot))
AND (`financial_year_param` IS NULL OR rd.financial_year = `financial_year_param`)
GROUP BY g.state
ORDER BY total_amount DESC;

-- unknown_owner · aggregate-only unknown-owner KPIs from Silver
-- (no owner names exposed; verified: 699 records / AUD 188,652.18,
--  all carrying the literal 'Unknown' label)
SELECT SUM(CASE WHEN Owner IS NULL OR UPPER(TRIM(COALESCE(Owner, ''))) IN ('', 'UNKNOWN', 'UNKNOWN OWNER', 'N/A') THEN COALESCE(Amount, 0) ELSE 0 END) AS unknown_owner_amount, SUM(CASE WHEN Owner IS NULL OR UPPER(TRIM(COALESCE(Owner, ''))) IN ('', 'UNKNOWN', 'UNKNOWN OWNER', 'N/A') THEN 1 ELSE 0 END) AS unknown_owner_records, SUM(CASE WHEN Owner IS NULL THEN 1 ELSE 0 END) AS owner_null_count, SUM(CASE WHEN Owner IS NOT NULL AND UPPER(TRIM(Owner)) = '' THEN 1 ELSE 0 END) AS owner_blank_count, SUM(CASE WHEN UPPER(TRIM(COALESCE(Owner, ''))) IN ('UNKNOWN', 'UNKNOWN OWNER', 'N/A') THEN 1 ELSE 0 END) AS owner_unknown_label_count, SUM(CASE WHEN Owner IS NOT NULL AND UPPER(TRIM(Owner)) NOT IN ('', 'UNKNOWN', 'UNKNOWN OWNER', 'N/A') THEN 1 ELSE 0 END) AS owner_named_count
FROM qld_unclaimed_money.silver.unclaimed_money_clean
WHERE snapshot_date = COALESCE(`snapshot_date_param`, (SELECT MAX(snapshot_date) FROM qld_unclaimed_money.gold.summary_snapshot));
