# Data Dictionary — QLD Unclaimed Money

Catalog: `qld_unclaimed_money`, schemas `bronze` / `silver` / `gold` / `audit`. All column lists below are taken from the actual Unity Catalog table definitions (information_schema), and all row counts from actual pipeline execution output for the latest full snapshot (2026-11-26; a second snapshot 2026-11-27 carries identical values).

**Snapshot convention**: snapshot-scoped tables carry a `snapshot_date DATE` column and are partitioned/scoped by it; no table ever aggregates across snapshots.

**Financial metric conventions (Gold)**: `client_count` = `COUNT(ClientId_ActNo)` (non-distinct — legacy Power BI parity, verified: 0 null client IDs in the data); `record_count` = all rows; percentages in `summary_by_sector` are relative to the entire snapshot; cumulative measures cumulate within one snapshot only.

---

## Bronze layer

### `bronze.unclaimed_money_snapshots` — raw register, one full snapshot
Grain: one source record per snapshot. Every column is STRING (source values preserved exactly as delivered).

| Column | Type | Notes |
| --- | --- | --- |
| `_id` | STRING | Government datastore row id |
| `ClientId_ActNo` | STRING | Client/account identifier |
| `Owner` | STRING | Owner name (PII — never propagated to Gold) |
| `Amount` | STRING | Raw amount string |
| `SenderName` | STRING | Organisation that lodged the money |
| `DateRec` | STRING | Raw receipt date |
| `PCode` | STRING | Raw postcode |
| `snapshot_date` | DATE | Snapshot partition |
| `ingested_at`, `bronze_ingested_at` | TIMESTAMP | Ingestion lineage |
| `source_file`, `source_resource_id`, `source_checksum`, `source_last_modified` | STRING/TIMESTAMP | Source lineage (file, CKAN resource id, SHA-256, source mtime) |

Row count: 2,570,442 (= source; zero loss).

### Reference staging (`bronze.*_raw`) — 7 recovered Power BI reference exports
All share lineage columns: `source_file STRING`, `source_sheet STRING`, `source_checksum STRING` (SHA-256, drives idempotent versioning), `ingested_at TIMESTAMP`.

| Table | Source file | Key columns |
| --- | --- | --- |
| `doc_mapping_raw` | Data.xlsx | `doc_id`, `doc`, `postcode`, `ratio` |
| `postcode_to_lga_raw` | postcode_to_lga_filtered.xlsx | `postcode`, `postcode_1` (duplicate verified identical then dropped in Silver), `lga_code_2011`, `lga_name_2011`, `ratio`, `percentage`, `popoulation` (source typo, corrected in Silver) |
| `postcode_to_sa2_raw` | SA2.xlsx | `postcode`, `postcode_1`, `sa2_maincode_2011`, `sa2_name_2011`, `ratio`, `percentage`, `sa2_population` |
| `lga_population_raw` | Queensland.xlsx | `lga_code`, `local_government_area`, `no` (2022 population), `_2023`, `no_2` (change), `percent`, `no_3`/`no_4`/`no_5` (natural increase / net internal / net overseas migration), `km2`, `persons_km2` |
| `sa2_population_raw` | SA2_population.xlsx | ASGS hierarchy `gccsa_code`→`sa4`→`sa3`→`sa2_code`/`sa2_name`, `_2022`, `_2023`, change/migration columns, `km2`, `persons_km2` |
| `years_raw` | Years.xlsx | `years` |
| `financial_years_raw` | FinancialYears.xlsx | `value`, `financial_year` |

> Provenance: these are *recovered* final-table exports from the original Power BI solution (headers already promoted, rows already filtered) — recorded as such in lineage columns and in `audit.reference_versions`.

---

## Silver layer

### `silver.unclaimed_money_clean` — typed, business-ruled register (grain: one source record per snapshot)

| Column | Type | Meaning |
| --- | --- | --- |
| `ClientId_ActNo` | STRING | Client/account id (verified: no null/blank values) |
| `Owner` | STRING | Owner name (retained in Silver for the aggregate-only Unknown-Owner diagnostic; excluded from Gold) |
| `Amount` | DECIMAL(14,2) | `try_cast` of raw amount; blank/invalid → NULL (never zeroed) |
| `SenderName` | STRING | As delivered (blank retained) |
| `DateRec` | TIMESTAMP | Parsed receipt date; blank/invalid → NULL |
| `Year`, `Month` | INT | Derived from DateRec (NULL when date invalid) |
| `Amount_Interval` | STRING | Ordered amount band, inclusive upper bounds (see `dim_amount_interval`); NULL amount → NULL band (Gold index 0 `Unknown`) |
| `Interval_Index` | INT | Band order index (1–16; 17 bands incl. `Unknown`) |
| `PCode` | STRING | Raw postcode (preserved) |
| `Postcode` | STRING | Normalised: null/blank/all-zero/non-numeric → `'Unknown'`; 1–3 digits zero-padded to 4 |
| `LineAmount` | DECIMAL | Mirrors Amount (legacy-report parity) |
| `Sector` | STRING | Keyword classification of SenderName (first match wins; null/blank sender → `'Others'`) |
| `snapshot_date` | DATE | Snapshot partition |

Row count: 2,570,442 per snapshot.

### `silver.sender_with_sector` — sender dimension source (grain: one distinct sender)
`SenderName STRING`, `Sector STRING`, `first_seen_snapshot_date DATE`, `last_seen_snapshot_date DATE`, `record_count LONG` — 9,918 senders, each mapping to exactly one sector (verified 0 conflicts).

### Silver reference tables (typed, deterministic rebuilds)

| Table | Grain / key | Notes |
| --- | --- | --- |
| `doc_mapping` | doc_id + postcode | Ratio filter >50, postcodes 1–9999, zero-padded to 4 chars |
| `postcode_to_lga` | postcode (verified 1:1, 2,653 rows) | 2011 ASGS LGA codes, zero-padded |
| `postcode_to_sa2` | postcode (verified 1:1, 2,653 rows) | 2011 ASGS SA2 codes |
| `lga_population` | lga_code | 2022/2023 populations + migration components; `population_reference_year` = 2023 |
| `sa2_population` | sa2_code | ASGS hierarchy, 2022/2023 populations; `population_reference_year` = 2023 |
| `years` | year | 126 rows, 1900–2025, no duplicates |
| `financial_years` | financial_year | 125 rows, 1900–2024 |

---

## Gold layer — star schema

### `gold.fact_unclaimed_money` (grain: one source record per snapshot)

| Column | Type | Notes |
| --- | --- | --- |
| `snapshot_date` | DATE | FK → `dim_snapshot_date` |
| `receipt_date` | DATE | FK → `dim_receipt_date.date` (NULL for the 2 invalid source dates) |
| `ClientId_ActNo` | STRING | Business identifier |
| `record_id` | STRING | Deterministic MD5 of (snapshot_date ‖ client id ‖ sender ‖ amount ‖ date ‖ postcode) — dedup/traceability key, verified unique |
| `postcode_key` | STRING | FK → `dim_geography.postcode` (jointly with `geography_reference_version`) |
| `sender_key` | STRING | FK → `dim_sender.sender_key` (MD5) |
| `amount_interval_key` | INT | FK → `dim_amount_interval.interval_index` |
| `Amount` | DECIMAL | Monetary value (NULL for the 2 invalid source amounts) |
| `LineAmount` | DECIMAL | Legacy parity mirror of Amount |
| `geography_reference_version` | STRING | FK component → `dim_geography` (checksum-derived version id) |

2,570,442 rows, total AUD 314,821,600.52 (reconciled to Silver to the cent).

### Dimensions

| Table | Grain / key | Rows | Important columns |
| --- | --- | --- | --- |
| `dim_geography` | postcode + `geography_reference_version` | 4,597 (current version; earlier versions preserved) | `state`, `au_state`, `doc_id`, `doc`, `lga_code`, `lga_name`, `lga_population`, `sa2_code`, `sa2_name`, `sa2_population`, `population_reference_year` (2023), `has_lga_mapping`/`has_sa2_mapping`/`has_doc_mapping`, `lga_population_available`/`sa2_population_available` — includes an explicit `Unknown` member for unmappable postcodes |
| `dim_sender` | `sender_key` (MD5) | 9,918 | `sender_name`, `sector`, `is_unknown_sender` (explicit UNKNOWN member) |
| `dim_receipt_date` | `date` | 40,471 (1916-02-01 → 2026-11-20) | `year`, `quarter`, `month`, `month_name`, `financial_year` (July–June), `financial_year_sort`, `financial_quarter` |
| `dim_snapshot_date` | `snapshot_date` | processed snapshots only | `snapshot_year`, `snapshot_month`, `snapshot_financial_year`, `snapshot_sequence`, `previous_available_snapshot_date`, `is_latest_snapshot` |
| `dim_amount_interval` | `interval_index` | 17 | `amount_interval` label — 16 ordered bands (0-1 … >100,000, inclusive upper bounds) + index 0 `Unknown` for invalid amounts |

### Summary tables (all snapshot-scoped; written via `replaceWhere`)

| Table | Grain | Rows (2026-11-26) | Key measures |
| --- | --- | --- | --- |
| `summary_snapshot` | snapshot_date | 2 snapshots (11-26, 11-27) | `total_unclaimed_amount`, `record_count`, `client_count`, `distinct_client_account_count`, `distinct_sender_count`, `average_amount`, `maximum_amount`, unknown-postcode measures, `other_sender_count`, previous-snapshot deltas (`previous_snapshot_date`, `previous_total_amount`, `previous_client_count`, `amount_change`, `amount_change_percentage`, `client_count_change`) |
| `summary_by_amount_interval` | snapshot × interval | 17 (all bands always present) | `client_count`, `record_count`, `total_amount` |
| `summary_by_financial_year` | snapshot × financial year (incl. `Unknown` FY rows) | 106 | `yearly_amount`, `yearly_client_count`, `record_count`, `cumulative_amount` (within snapshot), `qut_yearly_amount`, `qut_cumulative_amount` (QUT sender measures) |
| `summary_by_postcode` | snapshot × postcode | 4,495 (Unknown preserved) | geography attributes + `total_amount`, `client_count`, `record_count` |
| `summary_by_sa2` | snapshot × SA2 | 1,446 | `total_unclaimed_amount`, `client_count`, `record_count`, `sa2_population`, `population_available`, `amount_per_capita` (NULL where population missing/zero) |
| `summary_by_sector` | snapshot × sector | — | `total_amount`, `client_count`, `record_count`, `distinct_sender_count`, `amount_percentage`, `client_percentage` (vs whole snapshot) |
| `summary_by_sender` | snapshot × sender | — | `total_amount`, `client_count`, `record_count`, `unknown_postcode_*` measures, `has_unknown_postcode`, `is_other_sender` |
| `summary_by_state` | snapshot × state (incl. `Unknown`) | 9 | `total_amount`, `client_count`, `record_count` — client and record totals each sum exactly to 2,570,442 (verified) |

---

## Audit schema

| Table | Grain | Key columns |
| --- | --- | --- |
| `audit.pipeline_runs` | one row per notebook run (upserted via MERGE on `run_id`) | `run_id`, `notebook`, `snapshot_date`, `source_file`, per-layer record counts and financial totals, `invalid_amount_count`, `negative_amount_count`, `invalid_date_count`, `missing_postcode_count`, `duplicate_source_id_keys`, `duplicate_business_keys`, `dq_results` (JSON), `reference_versions` (JSON), `started_at`, `finished_at`, `processing_status`, `failure_details`, `gold_record_count`, `gold_amount_total`, `gold_fact_table` |
| `audit.reference_versions` | one row per reference file per run | `run_id`, `source_file`, `source_sheet`, `source_checksum`, `record_count`, `column_mapping`, `dropped_empty_columns`, `status`, `ingested_at` |

---

## Dashboard dataset mapping (24 local metric views)

| Dashboard dataset | Source | Used for |
| --- | --- | --- |
| `exec_kpi`, `snapshot_dates` | `summary_snapshot` | Page 1 executive KPIs and snapshot date picker |
| `amount_interval` | `summary_by_amount_interval` | Page 1 amount-interval chart |
| `finyear` | `summary_by_financial_year` | Page 1 yearly/cumulative trends |
| `sector` | `summary_by_sector` | Page 1 sector charts |
| `state` | `summary_by_state` | Page 2 state chart |
| `sa2_top20`, `postcode_geo`, `lga_agg`, `geo_quality` | `summary_by_sa2`, `summary_by_postcode` | Page 2 geography analysis |
| `sender_top30`, `sender_unknown` | `summary_by_sender` | Page 3 sender & sector analysis |
| `snapshot_history`, `sector_history`, `finyear_history` | summary tables (all snapshots, unparameterised) | Page 4 historical snapshots |
| `interval_drill`, `receipt_months` | fact + `dim_receipt_date` + `dim_amount_interval` | Page 5 interval drilldown (FY/month/snapshot parameters) |
| `sa2_monthly` | fact + dims with a zero-filled month spine | Page 6 top-8 QLD SA2 monthly per-capita (latest-completed-FY default derived in SQL) |
| `qut_kpi`, `qut_interval`, `qut_finyear` | fact + `dim_sender`, `summary_by_financial_year` | Pages 7–8 QUT analysis (QUT = `UPPER(sender_name) = 'QUEENSLAND UNIVERSITY OF TECHNOLOGY'`) |
| `qld_kpi`, `unknown_owner`, `state_fy` | `summary_by_state`, `silver.unclaimed_money_clean` (aggregate-only), fact + dims | Page 9 state report incl. Unknown-Owner KPIs (699 records / AUD 188,652.18, all literal `Unknown` labels — no names exposed) |

All snapshot-scoped dashboard datasets use the pattern `snapshot_date = COALESCE(:snapshot_date_param, (SELECT MAX(snapshot_date) FROM gold.summary_snapshot))` — an unset filter falls back to the latest snapshot.
