# Queensland Unclaimed Money — End-to-End Data Engineering Pipeline

A production-grade, fully automated medallion architecture pipeline on Databricks that ingests the Queensland Government's public **Unclaimed Money register** (~2.57 million records, AUD 314.8M), validates and reconciles it to the cent, models it as a star schema, and serves it through a native nine-page AI/BI analytical dashboard — with a complete audit trail and idempotent, retry-safe orchestration.

> Every metric quoted in this README was verified against actual pipeline execution output and reconciliation gates, not projected.

---

## Business Objective

The Queensland Government publishes an "Unclaimed Monies" register (bank accounts, life insurance, dividends and other monies held because the rightful owner cannot be located). The original reporting workflow was a manual Power BI solution with hand-maintained reference files.

This project replaces it with an automated, governed data platform:

* **Automated ingestion** of the full government snapshot on a schedule — no manual downloads
* **Zero-loss, zero-drift transformations** with financial reconciliation at every layer
* **Dimensional model** (star schema) purpose-built for analytical workloads
* **Audit-grade data quality gates** that fail the pipeline rather than publish bad data
* **Self-service analytics** through a nine-page native Databricks dashboard

## Technology Stack

| Component | Technology |
| --- | --- |
| Platform | Databricks (Unity Catalog, serverless compute, UC Volumes) |
| Processing | PySpark, Spark SQL |
| Storage | Delta Lake (ACID, `replaceWhere` incremental writes) |
| Ingestion | Python `requests` + CKAN open-data API (streaming, SHA-256 verified) |
| Orchestration | Lakeflow Jobs (multi-task, task-value chaining, retries) |
| Analytics | Native Databricks AI/BI dashboard (24 local metric-view datasets) |

## Government Data Source

* **Publisher**: Queensland Government open data portal (`data.qld.gov.au`)
* **Resource**: Unclaimed Monies register, CKAN resource ID `872065ae-ddfd-4b5f-ad15-e1935dadd883` (~2.57M records, updated regularly)
* **Challenge solved**: the resource's direct download URL is protected by an AWS WAF bot challenge (returns HTTP 202 with an empty body, which `raise_for_status()` does **not** catch). The pipeline uses the CKAN **datastore dump endpoint** instead, which streams the full CSV with a 200 OK.

## Architecture

```mermaid
flowchart LR
  A["data.qld.gov.au<br/>Unclaimed Money register (CKAN API)"] --> B["02_api_ingestion<br/>Streaming download · SHA-256 · CSV validation · JSON manifest"]
  B --> C[("UC Volume<br/>raw CSV snapshots + manifests")]
  C --> D["03_bronze_to_silver<br/>All-string Bronze · typed Silver · Power BI business rules · DQ gates"]
  E["Recovered Power BI reference<br/>Excel exports (7 files)"] --> D
  D --> F["04_silver_to_gold<br/>Star schema + 8 summary tables · 29-check reconciliation gate"]
  F --> G[("Gold layer<br/>fact_unclaimed_money + 5 dimensions + 8 summaries");
  subgraph AUDIT ["audit schema"]
    H[("pipeline_runs")] --> I[("reference_versions")]
  end
  D --> AUDIT
  F --> AUDIT
  F --> J["AI/BI Dashboard<br/>9 pages · 24 datasets · KPIs, trends, geography, QUT"]
  K["Lakeflow Job<br/>monthly schedule · retries · task-value chaining"] --> B
  K --> D
  K --> F
  K --> L["Automated dashboard refresh"] --> J
```

### Medallion layers

* **Bronze** — every source value preserved exactly as delivered (explicit all-string schema) plus lineage columns (checksum, source file, timestamps). Reference Excel exports land in checksum-versioned `*_raw` tables.
* **Silver** — typed, validated projection of the business rules from the original Power BI report: `DECIMAL(14,2)` amounts via `try_cast`, postcode normalisation (zero-padding, `Unknown` sentinel), the original ordered amount bands, and keyword-based sender-sector classification.
* **Gold** — a practical star schema (`fact_unclaimed_money` + 5 dimensions) plus 8 snapshot-scoped, dashboard-ready summary tables. A 29-check reconciliation gate must pass before any data is advertised downstream.

### Key engineering properties

* **Idempotency** — every snapshot-scoped write uses Delta `replaceWhere` on `snapshot_date`: reruns atomically replace only that snapshot's partition. Verified by dedicated in-pipeline idempotency tests (Bronze, Silver and Gold re-writes left counts, totals and summaries unchanged).
* **Historical snapshots** — each run appends a new full-file snapshot; nothing is ever aggregated across snapshots. Two snapshots are retained today (2026-11-26 and 2026-11-27) with snapshot-over-snapshot delta measures already computed.
* **Task-value chaining** — downstream tasks consume the upstream snapshot date/file/manifest path *from the SUCCESS manifest only*, so incomplete data can never be advertised.
* **Error handling** — job-level retries (2×, 60 s interval, retry-on-timeout), HTTP-level retries with backoff, atomic file publication (temp file + verification before publish, with rollback), and critical gates that fail the task on any reconciliation mismatch.
* **Audit logging** — every run writes counts, totals and quality metrics to `audit.pipeline_runs` (Gold results upserted idempotently by MERGE on `run_id`); reference-file versions with checksums land in `audit.reference_versions`.

## Verified Results (actual execution output)

| Measure | Result |
| --- | --- |
| Records ingested (source = Bronze = Silver = Gold) | **2,570,442** — zero loss at every layer |
| Financial total (Bronze = Silver = Gold = every summary) | **AUD 314,821,600.52** — reconciled to the cent |
| Gold critical validation gate | **29 / 29 checks PASS** |
| Duplicate keys (source `_id` and business keys) | 0 |
| Duplicate `record_id`s in the fact | 0 |
| Orphan foreign keys (geography, sender, interval, receipt date) | 0 |
| Cast failures (amount, date) | 0 (2 blank amounts and 2 blank dates in source — retained, never zeroed) |
| Negative amounts | 0 |
| Largest single amount | AUD 777,244.34 |
| Unknown-postcode records | 221,758 (8.63% — retained under an explicit `Unknown` member) |
| Geography dimension | 4,597 postcodes, versioned by reference-file checksums |
| Sender dimension | 9,918 senders (deterministic MD5 keys, one sector each — 0 conflicts) |
| Date dimension | 40,471 dates (1916-02-01 → 2026-11-20), July–June Australian financial years |
| Amount intervals | 17 ordered bands (incl. `Unknown` for invalid amounts) |
| Queensland share | 1,866,052 clients (72.6%) / AUD 181,975,281.26 (57.8%) |
| QUT (Queensland University of Technology) cohort | 15,939 records / AUD 4,514,015.74 (1.43% of total) |
| Dashboards served | 9 pages, 24 datasets, all reconciled to the Gold baselines |

**Amount-band distribution (verified, snapshot 2026-11-26):** 491,090 records (19.1%) sit in the AUD 10–25 band — the most common; the 119 records above AUD 100,000 alone hold AUD 22.5M (7.15% of total value).

## Project Achievements

* Built the complete pipeline — ingestion, medallion transformation, dimensional model, orchestration, dashboard — as an end-to-end working system on real 2.57M-record government data
* Diagnosed and worked around a production WAF bot-challenge failure mode on the government API that silently breaks naive download code (HTTP 202 + empty body)
* Reimplemented legacy Power BI business rules (postcode normalisation, amount bands, sector classification) as explicit, testable PySpark configuration
* Recovered and version-controlled 7 legacy reference datasets with SHA-256 checksum idempotency and full provenance metadata
* Achieved exact financial reconciliation (AUD 314,821,600.52) across four layers and seven summary tables — proved by a 29-check gate that runs on every execution
* Diagnosed and fixed a real production incident (an audit-write schema mismatch that failed the `bronze_to_silver` task in a scheduled run) and verified the repaired job end-to-end
* Automated dashboard refresh as a final pipeline task, closing the loop from API to analyst screen with no manual steps

## Known Limitations

* **Geography reference vintage mismatch** — the recovered postcode→LGA/SA2 mappings use 2011 ASGS codes; only 54/538 LGA codes and 259/1,447 SA2 codes match the 2022–23 population reference. Unmatched records are kept and reported (never discarded), but LGA/SA2 coverage is ~97.5% and DOC mapping covers 78.4% of known-postcode records.
* **Population figures** are the ABS 2023 Estimated Resident Population (Queensland only, by design) — per-capita metrics cover ~1.6M of 2.5M records and are not current-year values.
* **The monthly schedule is configured but not yet observed firing** — all recorded job runs so far were manually triggered; the visible history contains a failed run in `bronze_to_silver` (downstream tasks skipped) and a later successful end-to-end run after the fix, alongside successful standalone notebook executions recorded in the audit table.
* **Snapshot history is short** — two snapshots exist, and the source did not change between them, so the delta machinery is verified only with zero-change deltas so far.
* **Dashboard drilldown datasets that join the receipt-date dimension** exclude, by design, the 2 records with invalid receipt dates (state totals of 2,570,440 in those drilldowns vs 2,570,442 in Gold summaries).
* **Single-region population reference**: `Unknown`/interstate records carry null populations rather than estimates.

## Repository Contents

| File | Description |
| --- | --- |
| `README.md` | This overview |
| `architecture.md` | Component responsibilities, data flow, design decisions, pipeline and star-schema diagrams |
| `data_dictionary.md` | Every Bronze/Silver/Gold/audit table: purpose, grain, columns, keys, relationships |
| `data_quality.md` | Reconciliation methodology, actual audit results, tested vs designed-but-unverified functionality |
| `dashboard_queries.sql` | All 24 dashboard dataset SQL definitions (local metric views) |
| `job_config.yml` | Sanitised Lakeflow Job configuration (tasks, dependencies, schedule, retries) |

The three pipeline notebooks (`02_api_ingestion`, `03_bronze_to_silver`, `04_silver_to_gold`) and two environment notebooks live in the Databricks workspace; this repository documents them and exports their outputs. The raw financial register itself is not included (privacy — see below).

## Setup and Reproduction

1. **Prerequisites**: a Databricks workspace with Unity Catalog and serverless compute.
2. **Catalog**: create catalog `qld_unclaimed_money` with schemas `bronze`, `silver`, `gold`, `audit`, and a UC Volume (e.g. `raw/source_files`) for CSV snapshots, manifests and reference files.
3. **Reference data**: place the 7 recovered reference Excel exports under the volume's `reference/` folder (Data.xlsx, FinancialYears.xlsx, postcode_to_lga_filtered.xlsx, postcode_to_sa2 (SA2.xlsx), Queensland.xlsx, SA2_population.xlsx, Years.xlsx).
4. **Notebooks**: import `02_api_ingestion`, `03_bronze_to_silver`, `04_silver_to_gold` and wire the job per `job_config.yml` (task order: `api_ingestion` → `bronze_to_silver` → `silver_to_gold` → dashboard refresh).
5. **Run**: trigger the job (or run notebooks standalone — each auto-resolves the latest SUCCESS manifest/snapshot). Recorded notebook execution times for the 2.57M-record snapshot: Bronze→Silver ≈ 2–3 minutes, Silver→Gold ≈ 2–19 minutes; the reconciliation gate prints 29 PASS lines on success.
6. **Dashboard**: 24 datasets per `dashboard_queries.sql` can be recreated as local metric views; every snapshot-scoped dataset defaults to the latest snapshot via the `COALESCE(:snapshot_date_param, MAX(snapshot_date))` pattern.

## Privacy

* No raw financial register rows, owner names or account identifiers are exported in this repository — only aggregate counts and totals verified during pipeline execution.
* The dashboard's Unknown-Owner analysis is aggregate-only by design (no owner names exposed in any dataset).
* The government register itself is public data; the restraint above is deliberate best practice for portfolio publication.
* All workspace-specific identifiers (paths, IDs, run UUIDs) have been removed from the exported configuration.
