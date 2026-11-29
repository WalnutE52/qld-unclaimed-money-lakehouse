# Technical Architecture — QLD Unclaimed Money Pipeline

All components below are implemented and running in a Databricks workspace with Unity Catalog. Metrics quoted are from actual execution output (see `data_quality.md`).

## 1. Component responsibilities

| Component | Responsibility |
| --- | --- |
| `02_api_ingestion` (notebook) | Calls the CKAN `resource_show` API for metadata; downloads the full register via the datastore dump endpoint (WAF-safe); streams to a temp file with SHA-256 checksum and content-length verification; validates the CSV header; publishes the snapshot **atomically** (verified copy, rollback on failure); writes a JSON manifest; publishes task values **only from the SUCCESS manifest** |
| `03_bronze_to_silver` (notebook, 30 substantive cells) | Resolves and re-validates the manifest (existence, byte size, checksum); lands the snapshot in Bronze with an all-string schema; ingests 7 recovered reference Excel exports into checksum-versioned Bronze tables; builds the typed Silver layer with the original Power BI business rules; runs the data-quality and reconciliation gate; writes audit rows and task values |
| `04_silver_to_gold` (notebook, 18 cells) | Builds the versioned geography dimension, the sender/interval/date/snapshot dimensions, the financial fact table and 8 snapshot-scoped summaries; runs the 29-check reconciliation gate; upserts Gold results into the audit table; publishes task values |
| `QLD_Unclaimed_Money_ETL` (Lakeflow Job) | Orchestrates all three notebooks plus an automated dashboard refresh, on a monthly schedule, with retries and task-value chaining |
| `audit` schema | `pipeline_runs` (per-run lineage + reconciliation evidence) and `reference_versions` (per-reference-file checksums, column mappings, statuses) |
| AI/BI dashboard (9 pages) | 24 local metric-view datasets over the Gold layer; snapshot selection via a `snapshot_date_param` parameter that defaults to the latest snapshot |

## 2. End-to-end data flow

```mermaid
flowchart TD
  A["data.qld.gov.au CKAN API<br/>resource_show + datastore dump"] --> B["02_api_ingestion<br/>stream · sha256 · header check"]
  B --> V[("UC Volume: raw CSV + JSON manifest")]
  B -->|"task values from SUCCESS manifest"| C["03_bronze_to_silver"]
  V --> C
  R["7 recovered reference Excel files"] --> C
  C --> BR[("bronze schema")]
  C --> SV[("silver schema")]
  C -->|"gate: counts + financial totals + DQ"| AUD[("audit.pipeline_runs<br/>audit.reference_versions")]
  C -->|"task values: snapshot_date …"| D["04_silver_to_gold"]
  SV --> D
  D --> GD[("gold schema<br/>star schema + 8 summaries")]
  D -->|"29-check gate, then MERGE gold results"| AUD
  D -->|"task values: gold totals, status"| E["_dashboard_refresh"]
  GD --> DB["AI/BI dashboard (9 pages)"]
  E --> DB
```

## 3. Storage architecture

* **UC Volume** (`raw`): `source_files/unclaimed_money/unclaimed_money_<YYYY-MM-DD>.csv` snapshots, `source_files/logs/unclaimed_money_<YYYY-MM-DD>.json` manifests, `source_files/reference/` for the recovered Excel exports. Raw files are immutable; a snapshot present **without** its manifest halts processing for verification rather than overwriting.
* **Unity Catalog tables** in schemas `bronze`, `silver`, `gold`, `audit`. Bronze keeps every source value as delivered (all-string) plus lineage columns (`source_file`, `source_resource_id`, `source_checksum`, `source_last_modified`, `ingested_at`, `bronze_ingested_at`).
* **Delta Lake everywhere** — snapshot-scoped `replaceWhere` writes, partitioned by `snapshot_date` where applicable.

## 4. Medallion architecture

| Layer | Purpose | Key guarantees (verified) |
| --- | --- | --- |
| Bronze | Immutable, raw-faithful landing | All-string schema (typed casting is measured in Silver, not silent); zero row loss: source 2,570,442 = bronze 2,570,442 |
| Silver | Typed, business-rule projection | `try_cast` to decimal (unexpected cast failures: 0); invalid/blank values retained and counted, never zeroed or dropped; financial total reconciles to Bronze to the cent (314,821,600.52) |
| Gold | Dimensional model + dashboard summaries | 29-check gate before anything is advertised; fact and summaries idempotent per snapshot; Owner names deliberately excluded |

## 5. Snapshot ingestion strategy

* The source publishes a **full-file register** (no change-data-capture API), so the pipeline takes a complete snapshot each run and appends it as a new `snapshot_date` — history accumulates naturally and nothing is ever aggregated across snapshots.
* Same-day duplicate protection: if the CSV and its manifest already exist, ingestion is skipped.
* Snapshot-over-snapshot measures (`previous_snapshot_date`, `previous_total_amount`, `amount_change`, `amount_change_percentage`, `client_count_change`) are precomputed in `summary_snapshot`; with the two snapshots taken so far the delta is 0.00 (the source did not change between 2026-11-26 and 2026-11-27).

## 6. Incremental loading strategy

* **Snapshot tables** (bronze/silver/fact/summaries): Delta `replaceWhere` on `snapshot_date` — a rerun atomically replaces exactly that snapshot's partition. Verified by in-pipeline idempotency tests at every layer.
* **Reference tables**: SHA-256 checksum comparison — unchanged files are skipped (`SKIPPED_UNCHANGED`); changed files atomically replace the previous Bronze version, with history preserved in `audit.reference_versions`.
* **Dimensions**: `dim_geography` is **versioned** — every row is tagged with a `geography_reference_version` id derived from the audited reference checksums, so facts always resolve against the exact reference set they were built with; earlier versions are preserved. `dim_sender` uses deterministic MD5 keys stable across reruns; `dim_receipt_date` auto-extends with new dates; `dim_snapshot_date` contains only actually-processed snapshots.
* **Audit**: Gold results are upserted into `audit.pipeline_runs` via `MERGE` on `run_id` (a plain append duplicated a row once during development — fixed and verified idempotent).

## 7. Job dependencies and workflow

```mermaid
flowchart LR
  T1["api_ingestion<br/>retries ×2 · 60 s interval"] -->|"snapshot_date, snapshot_file, manifest_path"| T2["bronze_to_silver<br/>retries ×2 · 60 s"]
  T2 -->|"snapshot_date"| T3["silver_to_gold<br/>retries ×2 · 60 s"]
  T3 --> T4["_dashboard_refresh<br/>(SQL warehouse)"]
```

Job-level settings: `max_concurrent_runs: 1` (snapshot safety), queueing enabled, `performance_target: PERFORMANCE_OPTIMIZED`, monthly Quartz schedule `18 31 12 26 * ?` (Australia/Brisbane — the 26th of each month at 12:31:18), currently unpaused. See `job_config.yml`.

## 8. Task parameter passing

Parameters flow **only from upstream SUCCESS manifests** — never guessed:

| Producer | Published values | Consumer |
| --- | --- | --- |
| `02_api_ingestion` | `snapshot_date`, `snapshot_file`, `manifest_path`, `processing_status` | `bronze_to_silver` (receives all three file/location params) |
| `03_bronze_to_silver` | `snapshot_date`, `snapshot_file`, `manifest_path`, `bronze_table`, `silver_table`, `processed_record_count`, `processing_status` | `silver_to_gold` (consumes `snapshot_date`) |
| `04_silver_to_gold` | `snapshot_date`, `gold_fact_table`, `gold_record_count`, `gold_total_amount`, `processing_status` | dashboard refresh / run history |

`dbutils.jobs.taskValues.set()` is a no-op outside job runs, so every notebook also works standalone (auto-resolving the latest SUCCESS manifest / latest processed Silver snapshot; today's date is never used to pick input data).

## 9. Error handling and retry mechanisms

* **HTTP layer**: urllib3 `Retry(total=3, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])` on all API calls.
* **Job layer**: every notebook task — `max_retries: 2`, `min_retry_interval_millis: 60000`, `retry_on_timeout: true`; a failed task skips all downstream tasks.
* **Ingestion**: streaming download into a temp directory; content-length verification; CSV header validation; atomic publish with rollback (file and manifest both removed on any failure).
* **In-pipeline gates**: the Bronze→Silver gate (row counts, financial totals, amount sanity, duplicates) and the Gold 29-check gate raise before any data is advertised downstream.
* **Audit**: every run records `processing_status` and `failure_details`.
* **Production incident (real, fixed)**: after `audit.pipeline_runs` gained three Gold columns, notebook 03's positional audit INSERT no longer matched the table shape — a job run failed in `bronze_to_silver` and downstream tasks were skipped. Root cause diagnosed as a tuple-length mismatch against the widened table; fixed by padding the audit tuple with NULLs for the Gold columns (notebook 04 fills them via MERGE). The subsequent job run succeeded end-to-end, including the dashboard refresh.

## 10. Audit logging

* `audit.pipeline_runs` — one row per notebook run: record counts and financial totals per layer, quality metrics (invalid amounts/dates, unknown postcodes, duplicates), a JSON DQ summary, reference-version JSON, timestamps, processing status, and Gold record/amount/table. Seven successful rows are currently recorded across the two snapshots.
* `audit.reference_versions` — one row per reference file per run: file, sheet, SHA-256 checksum, row count, column mapping, dropped empty columns, status.

## 11. Design decisions and trade-offs

| Decision | Rationale |
| --- | --- |
| Full-file snapshots instead of CDC | The source offers no change feed; snapshot-dated partitions give exact reproducibility and safe point-in-time analysis |
| All-string Bronze | Cast failures become measurable events instead of silent data corruption; every value is preserved as delivered |
| Retain-and-report, never drop | 221,758 unknown-postcode records and 2 invalid amounts are kept under explicit `Unknown`/NULL members — totals still reconcile, and quality is visible rather than hidden |
| Versioned `dim_geography` | Reference files can change between runs; facts resolve against the checksum-identified reference set used to build them |
| `client_count = COUNT(ClientId_ActNo)` (non-distinct) | Deliberate parity with the legacy Power BI semantics; `record_count` and a distinct-account measure are carried alongside so the difference is explicit |
| Cumulative amounts cumulate **within one snapshot only** | Never across snapshots — each snapshot's yearly/cumulative curves are internally consistent |
| Gold excludes Owner names | PII minimisation; the Unknown-Owner diagnostic is aggregate-only, sourced from Silver |
| QUT measures precomputed in `summary_by_financial_year` | Keeps the dashboard's QUT pages a single-table read with no fact-table scans |

## 12. Star schema

```mermaid
flowchart LR
  F["fact_unclaimed_money<br/>grain: one source record per snapshot<br/>2,570,442 rows · record_id = md5 business key"]
  G["dim_geography<br/>key: postcode + geography_reference_version<br/>4,597 postcodes (current version)"]
  S["dim_sender<br/>sender_key (MD5) · 9,918 senders"]
  I["dim_amount_interval<br/>interval_index · 17 bands"]
  R["dim_receipt_date<br/>date · 40,471 dates · July–June FY"]
  P["dim_snapshot_date<br/>only processed snapshots"]
  F -->|"postcode_key + geography_reference_version"| G
  F -->|"sender_key"| S
  F -->|"amount_interval_key = interval_index"| I
  F -->|"receipt_date = date"| R
  F -->|"snapshot_date"| P
  F --> SUM["8 summary tables<br/>snapshot · amount_interval · sender · sector<br/>financial_year (incl. QUT) · postcode · sa2 · state"]
```

Verified join keys: `dim_amount_interval`'s key is `interval_index` (the fact's `amount_interval_key` references it), and `dim_geography` joins on `postcode` **plus** `geography_reference_version` — both are used by the dashboard datasets (see `dashboard_queries.sql`).
