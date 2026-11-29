# Data Quality & Reconciliation — QLD Unclaimed Money

Every number below is taken from actual pipeline execution output (notebook reconciliation gates, the `audit.pipeline_runs` table, or ad-hoc verification queries run against the Gold layer). Nothing is projected.

**Methodology** — the pipeline follows a *retain-and-report* philosophy: invalid, blank or unmappable values are never zeroed, dropped or silently transformed; they are preserved under explicit `Unknown`/NULL members, counted, and surfaced as quality metrics. Two hard gates protect downstream consumers:

1. **Bronze→Silver gate** (notebook 03): row counts, financial totals, amount sanity, duplicates — raises on failure.
2. **Gold 29-check gate** (notebook 04): record counts, financial totals, dimension key uniqueness, referential integrity, `record_id` uniqueness, and per-summary record/amount reconciliation — all 29 must PASS before the run publishes SUCCESS.

---

## 1. Record count reconciliation

| Stage | Records | Source |
| --- | --- | --- |
| Source CSV | 2,570,442 | ingestion manifest + notebook 03 |
| Bronze | 2,570,442 | notebook 03 (zero loss: all-string schema) |
| Silver | 2,570,442 | notebook 03 |
| Gold fact | 2,570,442 | notebook 04 + audit table |
| Gold summary totals (all 8 summaries) | 2,570,442 each (SA2: 2,289,442 — see §2) | 29-check gate output |

All seven recorded audit rows carry identical counts for their snapshot. The second snapshot (2026-11-27) also reconciles at 2,570,442 — the source register did not change between the two days.

## 2. Financial reconciliation

* Bronze raw total (`try_cast` DECIMAL(28,2)) = Silver typed total = **AUD 314,821,600.52** — reconciled to the cent at the gate.
* Gold fact total = **AUD 314,821,600.52**, and every full-scope summary's amount total matches: amount_interval, sector, state, sender, postcode, financial_year all reconcile exactly.
* `summary_by_sa2` reconciles to **AUD 231,035,134.52 over 2,289,442 records** — its documented scope: records with a known postcode AND an SA2 mapping (97.5% coverage, see §5). This is a coverage subset, not a data loss.
* Client totals: `summary_by_state` client_count and record_count each sum to exactly 2,570,442 (verified by query; also confirms zero null client identifiers — 0 records have null/blank `ClientId_ActNo`).

## 3. Null and invalid value handling (verified counts, snapshot 2026-11-26)

| Condition | Records | Handling |
| --- | --- | --- |
| Blank Amount (source) | 2 | Retained with NULL amount; Amount_Interval NULL (Gold band `Unknown`, index 0) |
| Unexpected amount cast failures | 0 | `try_cast` measured blank→NULL vs raw non-blank counts |
| Negative amounts | 0 | — |
| Blank receipt date (source) | 2 | Retained with NULL receipt date; Year/Month NULL |
| Unexpected date cast failures | 0 | Same measurement method |
| Blank postcode (source) | 145,502 | Normalised to `Unknown` (see §4) |
| Blank sender name (source) | 3 | Retained; sector classification defaults to `Others` |
| Largest single amount | AUD 777,244.34 | Amount sanity ceiling at the gate |

Nothing is discarded: source = bronze = silver = gold at 2,570,442 records throughout.

## 4. Unknown postcode handling

* The original Power BI rule (`PCode = 0 → 'Unknown'`) was extended, and documented, to cover null/blank/all-zero/non-numeric postcodes; 1–3 digit numerics are zero-padded to 4 digits (leading zeros are lost when Excel stores postcodes as numbers).
* Result: **221,758 records (8.63%) carry the `Unknown` postcode**, retained under an explicit `dim_geography` `Unknown` member (the `state = 'Unknown'` row in Gold summaries).
* Unknown-postcode measures are precomputed in `summary_snapshot` (client/record/sender/amount/percentage) and per-sender (`summary_by_sender.unknown_postcode_*`).
* The 29-check gate confirms `unknown_postcode_counts_match_silver` (221,758 = 221,758).

## 5. Geography mapping limitations (reported, not corrected)

The recovered reference mappings are 2011-ASGS-based; the population reference is 2022–23. Coverage of the 2,348,684 known-postcode records:

| Attribute | Records covered | Coverage |
| --- | --- | --- |
| State | 2,346,464 | 99.9% |
| LGA | 2,289,442 | 97.5% |
| SA2 | 2,289,442 | 97.5% |
| DOC (division) | 1,840,240 | 78.4% |

Postcode-level mapping: 4,494 distinct known postcodes in the snapshot, 2,551 covered by the LGA mapping. Code compatibility: 54/538 LGA codes and 259/1,447 SA2 mapping codes match the 2022–23 population reference (2011 boundaries vs 2021-based geography — expected, reported, not corrected). Mapping quality checks all pass: 0 duplicate postcode mappings (LGA and SA2, 2,653 rows each), 0 duplicate DOC keys.

**Design note (dashboard)**: the Gold summaries keep every record. Dashboard drilldown datasets that join `dim_receipt_date` (e.g. the State-by-FY chart) use an inner join and therefore exclude, by design, the 2 records with invalid receipt dates — those drilldowns show 2,570,440 client rows while the Gold state summary reconciles at 2,570,442. The difference is exactly the 2 invalid-date records.

## 6. Population reference limitations

* Populations are the **ABS 2023** Estimated Resident Population (reference year retained as an explicit column) — not current-year values.
* The population references are **Queensland datasets**: population is available for 1,606,506 (LGA) / 1,605,049 (SA2) of 2,570,442 records; interstate and `Unknown` regions carry NULL, never an estimate.
* `amount_per_capita` is NULL where population is missing/zero (never divided by zero); one validated population value per SA2 region is enforced by a dedicated gate check.

## 7. Duplicate detection (all zero)

| Check | Result |
| --- | --- |
| Duplicate source `_id` keys (within snapshot) | 0 |
| Duplicate business keys (client + date + amount + sender) | 0 |
| Duplicate `record_id` in Gold fact | 0 |
| Duplicate dimension keys (geography, sender, receipt date, snapshot date, amount interval) | 0 across all five |
| Senders mapped to more than one sector | 0 (9,918 senders, deterministic sector) |

## 8. Idempotency validation (tested in-pipeline on the real snapshot)

* **Bronze + Silver**: re-ran both snapshot-scoped writes — counts unchanged at 2,570,442, zero duplicates (Delta `replaceWhere` atomic replace).
* **Gold**: re-wrote the fact table and `summary_by_amount_interval` — 2,570,442 records / AUD 314,821,600.52 unchanged; summary stable at 17 rows.
* **Audit**: Gold results are upserted via `MERGE` on `run_id` — repeated runs per snapshot (three Bronze→Silver runs for 2026-11-26 are recorded) did not duplicate rows.
* **Reference data**: unchanged files (same SHA-256) are skipped — all 7 reference files returned `SKIPPED_UNCHANGED` on rerun.

## 9. Historical snapshot preservation

* Every write is scoped to one `snapshot_date` partition; reruns replace exactly that snapshot. Nothing is aggregated across snapshots — cumulative measures cumulate within a single snapshot only.
* Two snapshots are retained: **2026-11-26** and **2026-11-27**, each fully reconciled. The delta machinery is exercised and verified with a zero change: `previous_snapshot_date = 2026-11-26`, `amount_change = 0.00`, `amount_change_percentage = 0.0000`, `client_count_change = 0` (the source register did not change between the two days).
* `dim_snapshot_date` contains only actually-processed snapshots — never fictional or future dates.

## 10. Actual audit results (`audit.pipeline_runs`, sanitised — run IDs omitted)

| Notebook | Snapshot | Source / Bronze / Silver records | Silver total (AUD) | Invalid amt | Neg amt | Invalid date | Unknown postcode | Dup keys | Status | Gold records / total |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 03_bronze_to_silver | 2026-11-26 | 2,570,442 / 2,570,442 / 2,570,442 | 314,821,600.52 | 2 | 0 | 2 | 221,758 | 0 | SUCCESS | — / — |
| 03_bronze_to_silver | 2026-11-26 | (re-run, identical) | 314,821,600.52 | 2 | 0 | 2 | 221,758 | 0 | SUCCESS | — / — |
| 03_bronze_to_silver | 2026-11-26 | (re-run, identical) | 314,821,600.52 | 2 | 0 | 2 | 221,758 | 0 | SUCCESS | — / — |
| 04_silver_to_gold | 2026-11-26 | — / — / 2,570,442 | 314,821,600.52 | 2 | 0 | 2 | 221,758 | 0 | SUCCESS | 2,570,442 / 314,821,600.52 |
| 04_silver_to_gold | 2026-11-26 | (re-run, identical) | 314,821,600.52 | 2 | 0 | 2 | 221,758 | 0 | SUCCESS | 2,570,442 / 314,821,600.52 |
| 03_bronze_to_silver | 2026-11-27 | 2,570,442 / 2,570,442 / 2,570,442 | 314,821,600.52 | 2 | 0 | 2 | 221,758 | 0 | SUCCESS | — / — |
| 04_silver_to_gold | 2026-11-27 | — / — / 2,570,442 | 314,821,600.52 | 2 | 0 | 2 | 221,758 | 0 | SUCCESS | 2,570,442 / 314,821,600.52 |

All 7 recorded runs are SUCCESS. The 29-check Gold gate output for the 2026-11-26 snapshot ended: **`ALL CRITICAL VALIDATIONS PASSED (29 checks, 0 non-critical warnings)`**.

## 11. Verified dashboard reconciliation (sampling)

* All dashboard pages render values reconciled to the Gold baselines (2,570,442 records; AUD 314,821,600.52; 221,758 unknown postcodes; QLD 1,866,052 clients / AUD 181,975,281.26).
* QUT isolation: the QUT cumulative curve ends at exactly AUD 4,514,015.74, identical to the QUT KPI total (15,939 records, one distinct sender) — proving the sender filter cannot over- or under-match.
* Unknown-Owner diagnostic (Silver, aggregate-only): 699 records / AUD 188,652.18; all 699 carry the literal `Unknown` label (0 NULL, 0 blank, 2,569,743 named owners — 699 + 2,569,743 = 2,570,442, reconciling to the snapshot).

## 12. Tested vs designed-but-not-fully-tested

**Successfully tested (evidence above)**: end-to-end record/financial reconciliation at every layer; 29-check Gold gate; duplicate detection; idempotency at Bronze, Silver, Gold and audit level; reference checksum versioning; unknown-postcode and invalid-value retention; snapshot-scoped writes and multi-snapshot preservation (zero-change delta); QUT sender isolation; dashboard value reconciliation; a real production incident diagnosed and fixed (audit-write schema mismatch failed the `bronze_to_silver` task; repaired job then succeeded end-to-end including the automated dashboard refresh).

**Designed but not yet fully tested / known limitations**:

* **Monthly schedule firing** — the cron (`18 31 12 26 * ?`, Australia/Brisbane) is configured and unpaused, but every recorded job run was manually triggered; no scheduled firing has been observed yet.
* **Non-zero snapshot deltas** — the delta columns are exercised only with a zero change so far (the register was identical on both snapshot dates).
* **Alerting** — no email/webhook recipients are configured; failures are visible via the job UI and audit `failure_details` only.
* **2011-ASGS vs 2022–23 reference mismatch** — accepted and reported (§5); per-capita analyses are QLD-limited by the reference data, not by the pipeline.
* **Two dashboard datasets rely on the receipt-date inner join** (§5 design note) — documented behaviour, not a defect.
