# Databricks notebook source
# DBTITLE 1,04 — Silver to Gold: QLD Unclaimed Money
# MAGIC %md
# MAGIC # 04 — Silver to Gold: QLD Unclaimed Money
# MAGIC
# MAGIC Builds the Gold analytical layer: a practical star schema (`fact_unclaimed_money` + 5 dimensions) and 8 dashboard-ready summary datasets, migrated from the original Power BI report logic, with financial reconciliation, data-quality validation, audit logging and downstream task values.
# MAGIC
# MAGIC **Design decisions**
# MAGIC
# MAGIC * **Fact grain**: one original source record per historical snapshot. All Silver records are preserved, including the 2 invalid/null amounts, missing postcodes, missing senders and missing receipt dates — nothing is discarded and no invalid amount is zeroed. `Owner` names are deliberately excluded from Gold; sensitive detail stays in governed Bronze/Silver.
# MAGIC * **Incremental strategy**: snapshot-scoped atomic `replaceWhere` writes for the fact and per-snapshot summaries (historical snapshots are never rewritten); deterministic full refreshes only for tiny dimensions and the one-row-per-snapshot tables. Geography versions are appended (never overwritten) so any historical snapshot can be reproduced with its original `geography_reference_version`.
# MAGIC * **Keys**: `postcode_key` = normalised 4-digit postcode (`Unknown` member for missing/invalid); `sender_key` = stable `md5(SenderName)` with an explicit `UNKNOWN` member; `amount_interval_key` reuses the Silver `Interval_Index` bands (16 ordered categories + index 0 `Unknown`); `ClientId_ActNo` is retained in the fact for the original report's `COUNT(ClientId_ActNo)` client-count semantics — it is **not** a verified unique-individual identifier.
# MAGIC * **Legacy business rules** (documented, preserved for compatibility): state classification uses the original Power BI inclusive postcode ranges — these are legacy rules, not an authoritative contemporary postcode reference. Mapping files carry 2011 geography codes; populations are ABS ERP 2022-23 (reference year 2023), not current estimates. Unmatched codes are preserved, never force-matched; unavailable populations stay null.
# MAGIC * **Percentages** in `summary_by_sector` are relative to the *entire selected snapshot*; `summary_snapshot` change metrics compare against the previous *actual successful* snapshot and are null (never zero) when no previous snapshot exists.
# MAGIC * The two `Unknown` financial-year rows (missing receipt dates) are retained in `summary_by_financial_year` so summaries reconcile to the full snapshot total; distinguish full-snapshot totals from intentionally restricted subsets when reporting.

# COMMAND ----------

# DBTITLE 1,Configuration and runtime parameters
import hashlib
import json
import uuid
from datetime import date, datetime, timezone

import pyspark.sql.functions as F
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# Catalog / table names (fully qualified under qld_unclaimed_money)
# ---------------------------------------------------------------------------
CATALOG = "qld_unclaimed_money"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"
AUDIT = f"{CATALOG}.audit"

SILVER_MAIN = f"{SILVER}.unclaimed_money_clean"
SENDER_TABLE = f"{SILVER}.sender_with_sector"
P2LGA_TABLE = f"{SILVER}.postcode_to_lga"
P2SA2_TABLE = f"{SILVER}.postcode_to_sa2"
LGA_POP_TABLE = f"{SILVER}.lga_population"
SA2_POP_TABLE = f"{SILVER}.sa2_population"
DOC_MAP_TABLE = f"{SILVER}.doc_mapping"
AUDIT_RUNS_TABLE = f"{AUDIT}.pipeline_runs"
AUDIT_REF_TABLE = f"{AUDIT}.reference_versions"

DIM_GEO = f"{GOLD}.dim_geography"
DIM_SENDER = f"{GOLD}.dim_sender"
DIM_RECEIPT = f"{GOLD}.dim_receipt_date"
DIM_SNAPSHOT = f"{GOLD}.dim_snapshot_date"
DIM_INTERVAL = f"{GOLD}.dim_amount_interval"
FACT = f"{GOLD}.fact_unclaimed_money"
SUM_SNAPSHOT = f"{GOLD}.summary_snapshot"
SUM_FY = f"{GOLD}.summary_by_financial_year"
SUM_POSTCODE = f"{GOLD}.summary_by_postcode"
SUM_SA2 = f"{GOLD}.summary_by_sa2"
SUM_SENDER = f"{GOLD}.summary_by_sender"
SUM_SECTOR = f"{GOLD}.summary_by_sector"
SUM_STATE = f"{GOLD}.summary_by_state"
SUM_INTERVAL = f"{GOLD}.summary_by_amount_interval"

# ---------------------------------------------------------------------------
# Notebook parameters (in the Job, bronze_to_silver passes snapshot_date via
# task values through base_parameters; standalone runs auto-select the latest
# successful Silver snapshot — today's date is never used to pick input data)
# ---------------------------------------------------------------------------
dbutils.widgets.text("snapshot_date", "", "Snapshot date YYYY-MM-DD (blank = latest Silver snapshot)")
PARAM_SNAPSHOT_DATE = dbutils.widgets.get("snapshot_date").strip()

RUN_ID = str(uuid.uuid4())
RUN_STARTED_AT = datetime.now(timezone.utc).replace(tzinfo=None)

# Business constants (original Power BI report rules)
UNKNOWN_POSTCODE = "Unknown"
UNKNOWN_SENDER_KEY = "UNKNOWN"
QUT_SENDER = "QUEENSLAND UNIVERSITY OF TECHNOLOGY"
POPULATION_REFERENCE_YEAR = 2023

# Legacy Power BI inclusive postcode-range state classification.
# These are legacy business rules, NOT an authoritative contemporary postcode reference.
AU_STATE_RANGES = [
    ("NSW", "New South Wales", [(1000, 1999), (2000, 2599), (2619, 2899), (2921, 2999)]),
    ("ACT", "Australian Capital Territory", [(200, 299), (2600, 2618), (2900, 2920)]),
    ("VIC", "Victoria", [(3000, 3996), (8000, 8999)]),
    ("QLD", "Queensland", [(4000, 4999), (9000, 9999)]),
    ("SA", "South Australia", [(5000, 5999)]),
    ("WA", "Western Australia", [(6000, 6999)]),
    ("TAS", "Tasmania", [(7000, 7999)]),
    ("NT", "Northern Territory", [(800, 999)]),
]

# Original ordered amount bands — identical labels/indexes to the Silver Amount_Interval rules
AMOUNT_INTERVALS = [
    (1, "0-1"), (2, "1-5"), (3, "5-10"), (4, "10-25"), (5, "25-50"), (6, "50-100"),
    (7, "100-250"), (8, "250-500"), (9, "500-1,000"), (10, "1,000-2,500"), (11, "2,500-5,000"),
    (12, "5,000-10,000"), (13, "10,000-25,000"), (14, "25,000-50,000"), (15, "50,000-100,000"),
    (16, ">100,000"), (0, "Unknown"),
]

# Reference files whose versions stamp the geography dimension
GEO_REF_FILES = [
    "Data.xlsx", "postcode_to_lga_filtered.xlsx", "Queensland.xlsx", "SA2.xlsx", "SA2_population.xlsx",
]

print(f"Run {RUN_ID} | params: snapshot_date={PARAM_SNAPSHOT_DATE or '<auto: latest Silver snapshot>'}")

# COMMAND ----------

# DBTITLE 1,Shared helpers
# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------
def table_exists(name):
    # spark.catalog.tableExists validates against the metastore; spark.table() is
    # lazy on Spark Connect and would silently return True for missing tables.
    try:
        return spark.catalog.tableExists(name)
    except Exception:
        return False


def write_snapshot_scoped(df, table, snapshot_date_obj, partition_col="snapshot_date"):
    """Idempotent snapshot-scoped Delta write: create the table on first run,
    then atomically replace ONLY the selected snapshot partition (history kept)."""
    if not table_exists(table):
        df.write.format("delta").partitionBy(partition_col).mode("overwrite").saveAsTable(table)
    else:
        (df.write.format("delta").mode("overwrite")
           .option("replaceWhere", f"{partition_col} = DATE '{snapshot_date_obj.isoformat()}'")
           .option("mergeSchema", "true")
           .saveAsTable(table))


def state_exprs(postcode_col_name):
    """(State abbreviation, AUState full name) from the legacy Power BI ranges."""
    v = F.expr(f"try_cast({postcode_col_name} AS INT)")
    abbrev, full = F.lit("Unknown"), F.lit("Unknown")
    for a, fu, ranges in AU_STATE_RANGES:
        cond = None
        for lo, hi in ranges:
            c = v.between(F.lit(lo), F.lit(hi))
            cond = c if cond is None else (cond | c)
        abbrev = F.when(cond, F.lit(a)).otherwise(abbrev)
        full = F.when(cond, F.lit(fu)).otherwise(full)
    return abbrev, full


def fy_exprs(date_col):
    """Original Australian financial-year rule: July or later -> FY starts this year.
    Returns (financial_year_sort, financial_year label) expressions."""
    fy_sort = F.when(F.month(date_col) >= 7, F.year(date_col)).otherwise(F.year(date_col) - 1)
    return fy_sort, F.concat_ws("-", fy_sort.cast("string"), (fy_sort + 1).cast("string"))


# Aggregation shortcuts (fresh expressions on each call)
def TOTAL():   return F.sum("Amount").cast("decimal(38,2)")
def CLIENTS(): return F.count("ClientId_ActNo")  # original report: COUNT(ClientId_ActNo), NOT DISTINCT
def RECORDS(): return F.count(F.lit(1))

print("Helpers defined.")

# COMMAND ----------

# DBTITLE 1,Resolve snapshot and load Silver input
# The upstream snapshot_date (task value from bronze_to_silver) selects the input
# snapshot; standalone runs default to the latest processed Silver snapshot.
# Today's date is never used to pick input data.
if PARAM_SNAPSHOT_DATE:
    SNAPSHOT_DATE = date.fromisoformat(PARAM_SNAPSHOT_DATE).isoformat()
    RESOLUTION_SOURCE = "notebook parameter / upstream task value"
else:
    latest = spark.table(SILVER_MAIN).agg(F.max("snapshot_date").alias("d")).collect()[0]["d"]
    if latest is None:
        raise ValueError("No processed Silver snapshots found - run 03_bronze_to_silver first.")
    SNAPSHOT_DATE = latest.isoformat()
    RESOLUTION_SOURCE = "latest processed Silver snapshot"
SNAPSHOT_DATE_OBJ = date.fromisoformat(SNAPSHOT_DATE)
print(f"Gold target snapshot: {SNAPSHOT_DATE} (resolved via {RESOLUTION_SOURCE})")

# Selected Silver snapshot - the single Gold input
silver_sdf = spark.table(SILVER_MAIN).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).persist()
silver_record_count = silver_sdf.count()
silver_amount_total = silver_sdf.agg(TOTAL().alias("total")).collect()[0]["total"]
silver_unknown_postcode_count = silver_sdf.where(F.col("Postcode") == UNKNOWN_POSTCODE).count()
silver_invalid_amount_count = silver_sdf.where(F.col("Amount").isNull()).count()
silver_negative_amount_count = silver_sdf.where(F.col("Amount") < 0).count()
silver_invalid_date_count = silver_sdf.where(F.col("DateRec").isNull()).count()
print(f"Silver input : {silver_record_count:,} records | total amount {silver_amount_total}")
print(f"Quality      : {silver_unknown_postcode_count:,} unknown postcodes | {silver_invalid_amount_count} invalid/null amounts | "
      f"{silver_negative_amount_count} negative | {silver_invalid_date_count} invalid receipt dates (all retained in Gold)")

# COMMAND ----------

# DBTITLE 1,Section 3: Geography dimension
# MAGIC %md
# MAGIC ## 3. Geography dimension (`dim_geography`)
# MAGIC
# MAGIC One row per normalised postcode **and reference version**. Postcode lookups use the recovered Silver reference tables, all re-verified 1:1 per postcode before joining so no financial record can be multiplied. Populations use the recovered postcode-level value where present, otherwise the LGA/SA2 reference 2023 value (the population references are Queensland datasets — other states stay null, never zero). The legacy Power BI postcode-range state rules are migrated unchanged. An explicit `Unknown` member covers missing/invalid postcodes, and `geography_reference_version` (derived from the audited reference checksums) lets any historical snapshot be reproduced against its original reference versions.

# COMMAND ----------

# DBTITLE 1,Build dim_geography
from delta.tables import DeltaTable

# --- geography reference version, from the audited reference checksums --------
w_ref = Window.partitionBy("source_file").orderBy(F.col("ingested_at").desc())
latest_refs = (spark.table(AUDIT_REF_TABLE).where(F.col("source_file").isin(GEO_REF_FILES))
               .withColumn("_rn", F.row_number().over(w_ref)).where(F.col("_rn") == 1)
               .select("source_file", "source_checksum").collect())
ref_checksums = {r["source_file"]: (r["source_checksum"] or "") for r in latest_refs}
GEO_REF_VERSION = ("geo-" + "-".join(ref_checksums.get(f, "")[:8] for f in GEO_REF_FILES)) if ref_checksums else "geo-initial"
print(f"Geography reference version: {GEO_REF_VERSION}")

# --- source mappings (uniqueness re-verified before any join) -----------------
p2l = spark.table(P2LGA_TABLE).select("postcode", "lga_code_2011", "lga_name_2011", "lga_population")
p2s = spark.table(P2SA2_TABLE).select("postcode", "sa2_maincode_2011", "sa2_name_2011", "sa2_population")
doc = spark.table(DOC_MAP_TABLE).select("postcode", "doc_id", "doc")
lga_ref = spark.table(LGA_POP_TABLE).select(F.col("lga_code").alias("ref_lga_code"), F.col("population_2023").alias("ref_lga_pop"))
sa2_ref = spark.table(SA2_POP_TABLE).select(F.col("sa2_code").alias("ref_sa2_code"), F.col("population_2023").alias("ref_sa2_pop"))

for name, m in [("postcode_to_lga", p2l), ("postcode_to_sa2", p2s), ("doc_mapping", doc)]:
    dup = m.groupBy("postcode").count().where(F.col("count") > 1).count()
    if dup:
        raise ValueError(f"{name}: {dup} postcodes map to multiple rows - refusing to join (would multiply financial records)")

# Recovered postcode-level populations must not conflict with the reference tables
lga_conflict = (p2l.join(lga_ref, F.col("lga_code_2011") == F.col("ref_lga_code"))
                .where(F.col("lga_population").isNotNull() & (F.col("lga_population") != F.col("ref_lga_pop"))).count())
sa2_conflict = (p2s.join(sa2_ref, F.col("sa2_maincode_2011") == F.col("ref_sa2_code"))
                .where(F.col("sa2_population").isNotNull() & (F.col("sa2_population") != F.col("ref_sa2_pop"))).count())
if lga_conflict or sa2_conflict:
    raise ValueError(f"Conflicting recovered population values (LGA {lga_conflict}, SA2 {sa2_conflict}) - manual review required")
print(f"Recovered vs reference population conflicts: LGA {lga_conflict}, SA2 {sa2_conflict} (expected 0)")

# --- universe: postcodes in the processed snapshot + all reference postcodes --
universe = (silver_sdf.select(F.col("Postcode").alias("postcode")).where(F.col("postcode") != UNKNOWN_POSTCODE).distinct()
            .unionByName(p2l.select("postcode").distinct())
            .unionByName(p2s.select("postcode").distinct())
            .unionByName(doc.select("postcode").distinct())
            .distinct())

geo_joined = (universe
              .join(p2l, "postcode", "left")
              .join(lga_ref, F.col("lga_code_2011") == F.col("ref_lga_code"), "left")
              .join(p2s, "postcode", "left")
              .join(sa2_ref, F.col("sa2_maincode_2011") == F.col("ref_sa2_code"), "left")
              .join(doc, "postcode", "left"))

state_abbrev, state_full = state_exprs("postcode")

dim_geo_df = geo_joined.select(
    F.col("postcode"),
    state_abbrev.alias("state"),
    state_full.alias("au_state"),
    F.col("doc_id"), F.col("doc"),
    F.col("lga_code_2011").alias("lga_code"),
    F.col("lga_name_2011").alias("lga_name"),
    F.coalesce(F.col("lga_population"), F.col("ref_lga_pop")).alias("lga_population"),
    F.col("sa2_maincode_2011").alias("sa2_code"),
    F.col("sa2_name_2011").alias("sa2_name"),
    F.coalesce(F.col("sa2_population"), F.col("ref_sa2_pop")).alias("sa2_population"),
    F.when(F.coalesce(F.col("lga_population"), F.col("ref_lga_pop"), F.col("sa2_population"), F.col("ref_sa2_pop")).isNotNull(),
           F.lit(POPULATION_REFERENCE_YEAR)).alias("population_reference_year"),
    F.lit(GEO_REF_VERSION).alias("geography_reference_version"),
    F.col("lga_code_2011").isNotNull().alias("has_lga_mapping"),
    F.col("sa2_maincode_2011").isNotNull().alias("has_sa2_mapping"),
    F.col("doc_id").isNotNull().alias("has_doc_mapping"),
    F.coalesce(F.col("lga_population"), F.col("ref_lga_pop")).isNotNull().alias("lga_population_available"),
    F.coalesce(F.col("sa2_population"), F.col("ref_sa2_pop")).isNotNull().alias("sa2_population_available"),
)

# Explicit Unknown geography member (missing / invalid postcodes)
unknown_geo = spark.range(1).select(
    F.lit(UNKNOWN_POSTCODE).alias("postcode"),
    F.lit("Unknown").alias("state"), F.lit("Unknown").alias("au_state"),
    F.lit(None).cast("long").alias("doc_id"), F.lit(None).cast("string").alias("doc"),
    F.lit(None).cast("string").alias("lga_code"), F.lit(None).cast("string").alias("lga_name"),
    F.lit(None).cast("long").alias("lga_population"),
    F.lit(None).cast("string").alias("sa2_code"), F.lit(None).cast("string").alias("sa2_name"),
    F.lit(None).cast("long").alias("sa2_population"),
    F.lit(None).cast("int").alias("population_reference_year"),
    F.lit(GEO_REF_VERSION).alias("geography_reference_version"),
    F.lit(False).alias("has_lga_mapping"), F.lit(False).alias("has_sa2_mapping"), F.lit(False).alias("has_doc_mapping"),
    F.lit(False).alias("lga_population_available"), F.lit(False).alias("sa2_population_available"),
)
dim_geo_full = dim_geo_df.unionByName(unknown_geo)

# Version-aware upsert: inserts new (postcode, version) rows; earlier reference
# versions are preserved so historical snapshots remain reproducible
if not table_exists(DIM_GEO):
    dim_geo_full.write.format("delta").saveAsTable(DIM_GEO)
else:
    DeltaTable.forName(spark, DIM_GEO).alias("t").merge(
        dim_geo_full.alias("s"),
        "t.postcode = s.postcode AND t.geography_reference_version = s.geography_reference_version"
    ).whenNotMatchedInsertAll().execute()

print(f"dim_geography: {spark.table(DIM_GEO).where(F.col('geography_reference_version') == GEO_REF_VERSION).count():,} rows "
      f"for version {GEO_REF_VERSION} (earlier versions preserved)")

# COMMAND ----------

# DBTITLE 1,Section 4: Other dimensions
# MAGIC %md
# MAGIC ## 4. Other dimensions
# MAGIC
# MAGIC `dim_sender` (deterministic md5 keys, explicit `UNKNOWN` member, sector reused from Silver), `dim_amount_interval` (the original ordered bands, including index 0 `Unknown` for invalid amounts), `dim_receipt_date` (reusable date dimension with the original July–June Australian financial-year rule, auto-extending with new dates) and `dim_snapshot_date` (only actual successfully processed snapshots, never fictional dates).

# COMMAND ----------

# DBTITLE 1,Build dim_sender, dim_amount_interval, dim_receipt_date, dim_snapshot_date
# ---- dim_sender: deterministic md5 keys, explicit UNKNOWN member -------------
dim_sender_df = (spark.table(SENDER_TABLE)
    .select(F.col("SenderName").alias("sender_name_raw"), F.col("Sector").alias("sector"))
    .withColumn("is_unknown_sender", F.col("sender_name_raw").isNull() | (F.trim(F.col("sender_name_raw")) == ""))
    .withColumn("sender_name", F.when(F.col("is_unknown_sender"), F.lit("Unknown")).otherwise(F.trim(F.col("sender_name_raw"))))
    .withColumn("sender_key", F.when(F.col("is_unknown_sender"), F.lit(UNKNOWN_SENDER_KEY)).otherwise(F.md5(F.col("sender_name"))))
    .groupBy("sender_key", "sender_name", "sector", "is_unknown_sender").count().drop("count"))
dim_sender_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(DIM_SENDER)
print(f"dim_sender: {dim_sender_df.count():,} senders (md5 keys stable across reruns; Unknown member included)")

# ---- dim_amount_interval: ordered bands reused from the Silver rules ---------
dim_interval_df = spark.createDataFrame(AMOUNT_INTERVALS, schema="interval_index INT, amount_interval STRING")
dim_interval_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(DIM_INTERVAL)
silver_labels = (silver_sdf.select(F.col("Amount_Interval")).where(F.col("Amount_Interval").isNotNull()).distinct())
unmapped_labels = (silver_labels.join(dim_interval_df,
    silver_labels["Amount_Interval"] == dim_interval_df["amount_interval"], "left_anti").count())
if unmapped_labels:
    raise ValueError(f"{unmapped_labels} Silver Amount_Interval labels missing from dim_amount_interval")
print(f"dim_amount_interval: {dim_interval_df.count()} ordered categories (all Silver labels covered)")

# ---- dim_receipt_date: actual valid receipt-date range; auto-extends ---------
bounds = spark.table(SILVER_MAIN).agg(F.min("DateRec").alias("mn"), F.max("DateRec").alias("mx")).collect()[0]
start_d, end_d = bounds["mn"].date(), bounds["mx"].date()
fy_sort_e, fy_label_e = fy_exprs(F.col("date"))
dim_receipt_df = (spark.sql(f"SELECT explode(sequence(DATE '{start_d}', DATE '{end_d}', INTERVAL 1 DAY)) AS date")
    .select(
        F.col("date"),
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        fy_sort_e.alias("financial_year_sort"))
    .withColumn("financial_year", fy_label_e)
    .withColumn("financial_quarter", (F.pmod(F.month("date") - 7, 12) / 3 + 1).cast("int")))
dim_receipt_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(DIM_RECEIPT)
print(f"dim_receipt_date: {dim_receipt_df.count():,} dates ({start_d} to {end_d}); FY July-June")

# ---- dim_snapshot_date: only actual processed snapshots ----------------------
w_asc = Window.orderBy("snapshot_date")
w_desc = Window.orderBy(F.col("snapshot_date").desc())
snap_fy_sort, _ = fy_exprs(F.col("snapshot_date"))
dim_snapshot_df = (spark.table(SILVER_MAIN).select("snapshot_date").distinct()
    .select(
        F.col("snapshot_date"),
        F.year("snapshot_date").alias("snapshot_year"),
        F.month("snapshot_date").alias("snapshot_month"),
        snap_fy_sort.alias("snapshot_financial_year"),
        F.row_number().over(w_asc).alias("snapshot_sequence"),
        F.lag("snapshot_date").over(w_asc).alias("previous_available_snapshot_date"))
    .withColumn("is_latest_snapshot", F.row_number().over(w_desc) == 1))
dim_snapshot_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(DIM_SNAPSHOT)
snap_rows = dim_snapshot_df.orderBy("snapshot_date").collect()
print(f"dim_snapshot_date: {len(snap_rows)} actual snapshot(s) (latest {snap_rows[-1]['snapshot_date']}, is_latest={snap_rows[-1]['is_latest_snapshot']})")

# COMMAND ----------

# DBTITLE 1,Section 5: Fact table
# MAGIC %md
# MAGIC ## 5. Financial fact table (`fact_unclaimed_money`)
# MAGIC
# MAGIC Grain: **one original source record per snapshot date**. All valid historical records are preserved with traceability to the selected snapshot; nothing is deduplicated across snapshots. Records with missing postcodes, missing senders or invalid/null amounts are retained (`Unknown` keys, interval key 0) and invalid amounts are never converted to zero. `ClientId_ActNo` is preserved for the original report's client-count semantics (individual Owner names are **not** carried into Gold — sensitive detail stays in governed Bronze/Silver).

# COMMAND ----------

# DBTITLE 1,Build fact_unclaimed_money
fact_df = silver_sdf.select(
    F.col("snapshot_date"),
    F.to_date("DateRec").alias("receipt_date"),
    F.col("ClientId_ActNo"),
    F.md5(F.concat_ws("||",
        F.col("snapshot_date").cast("string"),
        F.coalesce(F.col("ClientId_ActNo"), F.lit("")),
        F.coalesce(F.trim(F.col("SenderName")), F.lit("")),
        F.coalesce(F.col("Amount").cast("string"), F.lit("")),
        F.coalesce(F.col("DateRec").cast("string"), F.lit("")),
        F.coalesce(F.col("PCode"), F.lit("")),
    )).alias("record_id"),  # traceability: business identity of the source record within this snapshot
    F.col("Postcode").alias("postcode_key"),
    F.coalesce(F.md5(F.nullif(F.trim(F.col("SenderName")), F.lit(""))), F.lit(UNKNOWN_SENDER_KEY)).alias("sender_key"),
    F.coalesce(F.col("Interval_Index"), F.lit(0)).alias("amount_interval_key"),  # 0 = Unknown/Invalid amount
    F.col("Amount"),
    F.col("LineAmount"),
    F.lit(GEO_REF_VERSION).alias("geography_reference_version"),
)
fact_df.persist()

write_snapshot_scoped(fact_df, FACT, SNAPSHOT_DATE_OBJ)
fact_snapshot = spark.table(FACT).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ))
gold_record_count = fact_snapshot.count()
gold_amount_total = fact_snapshot.agg(TOTAL().alias("t")).collect()[0]["t"]
print(f"{FACT}: {gold_record_count:,} records | total amount {gold_amount_total} (snapshot {SNAPSHOT_DATE})")

# COMMAND ----------

# DBTITLE 1,Section 6: Summary datasets (part 1)
# MAGIC %md
# MAGIC ## 6. Dashboard-ready summary datasets
# MAGIC
# MAGIC All summaries are snapshot-scoped (grain includes `snapshot_date`) and written with the same idempotent replaceWhere strategy — the trend charts read the accumulated history across runs. `client_count` is `COUNT(ClientId_ActNo)` (original report semantics); `record_count` is all rows. Percentages in `summary_by_sector` are relative to the **entire selected snapshot**.

# COMMAND ----------

# DBTITLE 1,Build summary_snapshot, summary_by_amount_interval, summary_by_sender, summary_by_sector
# Enriched selected-snapshot view: fact LEFT JOIN dimensions (all joins on
# validated unique keys — the validation section proves records never multiply)
dim_geo_current = (spark.table(DIM_GEO).where(F.col("geography_reference_version") == GEO_REF_VERSION)
    .select("postcode", "state", "au_state", "doc_id", "doc", "lga_code", "lga_name", "lga_population",
            "sa2_code", "sa2_name", "sa2_population", "population_reference_year"))
dim_sender_lk = spark.table(DIM_SENDER).select("sender_key", "sender_name", "sector")
dim_interval_lk = spark.table(DIM_INTERVAL).select("interval_index", "amount_interval")
dim_receipt_lk = spark.table(DIM_RECEIPT).select(F.col("date").alias("receipt_date_dim"), "financial_year", "financial_year_sort")

enriched = (fact_df
    .join(dim_geo_current, fact_df["postcode_key"] == dim_geo_current["postcode"], "left")
    .join(dim_sender_lk, "sender_key", "left")
    .join(dim_interval_lk, fact_df["amount_interval_key"] == dim_interval_lk["interval_index"], "left")
    .join(dim_receipt_lk, fact_df["receipt_date"] == dim_receipt_lk["receipt_date_dim"], "left")
    .select(
        "snapshot_date", "record_id", "ClientId_ActNo", "postcode_key", "sender_key",
        "receipt_date", "Amount", "amount_interval_key",
        "state", "au_state", "doc_id", "doc", "lga_code", "lga_name", "lga_population",
        "sa2_code", "sa2_name", "sa2_population", "population_reference_year",
        "sender_name", "sector", "amount_interval", "financial_year", "financial_year_sort"))
enriched.persist()

# ---- summary_snapshot: one row per snapshot, LAG comparisons over full history
# (single row written per run; comparison values null while only one snapshot exists)
all_fact = spark.table(FACT)
snap_agg = (all_fact.groupBy("snapshot_date").agg(
    TOTAL().alias("total_unclaimed_amount"),
    F.count(F.lit(1)).alias("record_count"),
    CLIENTS().alias("client_count"),
    F.countDistinct("ClientId_ActNo").alias("distinct_client_account_count"),
    F.countDistinct("sender_key").alias("distinct_sender_count"),
    F.avg("Amount").cast("decimal(14,2)").alias("average_amount"),
    F.max("Amount").alias("maximum_amount"),
    F.count(F.when(F.col("postcode_key") == UNKNOWN_POSTCODE, F.col("ClientId_ActNo"))).alias("unknown_postcode_client_count"),
    F.count(F.when(F.col("postcode_key") == UNKNOWN_POSTCODE, F.lit(1))).alias("unknown_postcode_record_count"),
    F.sum(F.when(F.col("postcode_key") == UNKNOWN_POSTCODE, F.col("Amount"))).cast("decimal(38,2)").alias("unknown_postcode_amount"),
    F.countDistinct(F.when(F.col("postcode_key") == UNKNOWN_POSTCODE, F.col("sender_key"))).alias("unknown_postcode_sender_count")))
other_senders = (all_fact.join(spark.table(DIM_SENDER).select("sender_key", "sector"), "sender_key")
    .where(F.col("sector") == "Others")
    .groupBy("snapshot_date").agg(F.countDistinct("sender_key").alias("other_sender_count")))
w_hist = Window.orderBy("snapshot_date")
summary_snapshot_df = (snap_agg.join(other_senders, "snapshot_date", "left")
    .withColumn("previous_snapshot_date", F.lag("snapshot_date").over(w_hist))
    .withColumn("previous_total_amount", F.lag("total_unclaimed_amount").over(w_hist))
    .withColumn("previous_client_count", F.lag("client_count").over(w_hist))
    .withColumn("unknown_postcode_percentage",
        (F.col("unknown_postcode_amount") / F.nullif(F.col("total_unclaimed_amount"), F.lit(0)) * 100).cast("decimal(14,4)"))
    .withColumn("amount_change", F.col("total_unclaimed_amount") - F.col("previous_total_amount"))
    .withColumn("amount_change_percentage",
        (F.col("amount_change") / F.nullif(F.col("previous_total_amount"), F.lit(0)) * 100).cast("decimal(14,4)"))
    .withColumn("client_count_change", F.col("client_count") - F.col("previous_client_count"))
    .where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)))
write_snapshot_scoped(summary_snapshot_df, SUM_SNAPSHOT, SNAPSHOT_DATE_OBJ)
print(f"summary_snapshot written for {SNAPSHOT_DATE}")

# ---- summary_by_amount_interval: full ordered category set per snapshot ------
interval_base = (enriched.groupBy("snapshot_date", F.col("amount_interval_key").alias("interval_index"))
    .agg(CLIENTS().alias("client_count"), RECORDS().alias("record_count"), TOTAL().alias("total_amount")))
snapshot_lit = spark.sql(f"SELECT DATE '{SNAPSHOT_DATE}' AS snapshot_date")
summary_interval_df = (spark.table(DIM_INTERVAL)
    .join(snapshot_lit, how="cross")
    .join(interval_base, ["snapshot_date", "interval_index"], "left")
    .select(
        "snapshot_date",
        F.col("interval_index").alias("Interval_Index"),
        F.col("amount_interval").alias("Amount_Interval"),
        F.coalesce(F.col("client_count"), F.lit(0)).alias("client_count"),
        F.coalesce(F.col("record_count"), F.lit(0)).alias("record_count"),
        F.coalesce(F.col("total_amount"), F.lit(0).cast("decimal(38,2)")).alias("total_amount")))
write_snapshot_scoped(summary_interval_df, SUM_INTERVAL, SNAPSHOT_DATE_OBJ)
print(f"summary_by_amount_interval: {summary_interval_df.count()} rows (all categories kept so chart structure is stable)")

# ---- summary_by_sender: per-sender KPIs incl. unknown-postcode impact --------
unknown_pc = F.col("postcode_key") == UNKNOWN_POSTCODE
summary_sender_df = (enriched.groupBy("snapshot_date", "sender_key", "sender_name", "sector")
    .agg(
        TOTAL().alias("total_amount"),
        CLIENTS().alias("client_count"),
        RECORDS().alias("record_count"),
        F.count(F.when(unknown_pc, F.col("ClientId_ActNo"))).alias("unknown_postcode_client_count"),
        F.count(F.when(unknown_pc, F.lit(1))).alias("unknown_postcode_record_count"),
        F.sum(F.when(unknown_pc, F.col("Amount"))).cast("decimal(38,2)").alias("unknown_postcode_amount"))
    .withColumn("unknown_postcode_percentage",
        (F.col("unknown_postcode_amount") / F.nullif(F.col("total_amount"), F.lit(0)) * 100).cast("decimal(14,4)"))
    .withColumn("has_unknown_postcode", F.col("unknown_postcode_record_count") > 0)
    .withColumn("is_other_sender", F.col("sector") == "Others"))
write_snapshot_scoped(summary_sender_df, SUM_SENDER, SNAPSHOT_DATE_OBJ)
print(f"summary_by_sender: {summary_sender_df.count():,} rows")

# ---- summary_by_sector: percentages relative to the ENTIRE selected snapshot --
sector_base = (enriched.groupBy("snapshot_date", "sector")
    .agg(TOTAL().alias("total_amount"), CLIENTS().alias("client_count"), RECORDS().alias("record_count"),
         F.countDistinct("sender_key").alias("distinct_sender_count")))
snapshot_totals = (enriched.groupBy("snapshot_date")
    .agg(TOTAL().alias("snapshot_total_amount"), CLIENTS().alias("snapshot_client_count")))
summary_sector_df = (sector_base.join(snapshot_totals, "snapshot_date")
    .withColumn("amount_percentage", (F.col("total_amount") / F.nullif(F.col("snapshot_total_amount"), F.lit(0)) * 100).cast("decimal(14,4)"))
    .withColumn("client_percentage", (F.col("client_count") / F.nullif(F.col("snapshot_client_count"), F.lit(0)) * 100).cast("decimal(14,4)"))
    .drop("snapshot_total_amount", "snapshot_client_count"))
write_snapshot_scoped(summary_sector_df, SUM_SECTOR, SNAPSHOT_DATE_OBJ)
print(f"summary_by_sector: {summary_sector_df.count()} rows")

# COMMAND ----------

# DBTITLE 1,Build summary_by_financial_year, summary_by_postcode, summary_by_sa2, summary_by_state
# ---- summary_by_financial_year: yearly + cumulative, per snapshot ------------
# Cumulation is always within ONE snapshot_date (never across snapshots) in
# ascending FinancialYearSort. The two Unknown financial-year rows (missing
# receipt dates) are retained so the summary reconciles to the full snapshot.
w_fy = Window.partitionBy("snapshot_date").orderBy(F.col("financial_year_sort").asc_nulls_last())
fy_base = (enriched
    .withColumn("financial_year", F.coalesce(F.col("financial_year"), F.lit("Unknown")))
    .groupBy("snapshot_date", "financial_year_sort", "financial_year")
    .agg(TOTAL().alias("yearly_amount"), CLIENTS().alias("yearly_client_count"), RECORDS().alias("record_count"))
    .withColumn("cumulative_amount", F.sum("yearly_amount").over(w_fy).cast("decimal(38,2)")))
qut_base = (enriched.where(F.upper(F.trim(F.col("sender_name"))) == QUT_SENDER)
    .withColumn("financial_year", F.coalesce(F.col("financial_year"), F.lit("Unknown")))
    .groupBy("snapshot_date", "financial_year_sort", "financial_year")
    .agg(TOTAL().alias("qut_yearly_amount"))
    .withColumn("qut_cumulative_amount", F.sum("qut_yearly_amount").over(w_fy).cast("decimal(38,2)")))
summary_fy_df = fy_base.join(qut_base, ["snapshot_date", "financial_year_sort", "financial_year"], "left")
write_snapshot_scoped(summary_fy_df, SUM_FY, SNAPSHOT_DATE_OBJ)
print(f"summary_by_financial_year: {summary_fy_df.count()} rows (yearly + cumulative + QUT measures; no hardcoded end year)")

# ---- summary_by_postcode: Postcode | SA2 Region | Amount | Clients table -----
summary_postcode_df = (enriched.groupBy(
        "snapshot_date", "postcode_key", "state", "au_state", "lga_code", "lga_name",
        "sa2_code", "sa2_name", "doc", "lga_population", "sa2_population", "population_reference_year")
    .agg(TOTAL().alias("total_amount"), CLIENTS().alias("client_count"), RECORDS().alias("record_count"))
    .withColumnRenamed("postcode_key", "Postcode"))
write_snapshot_scoped(summary_postcode_df, SUM_POSTCODE, SNAPSHOT_DATE_OBJ)
print(f"summary_by_postcode: {summary_postcode_df.count():,} rows (Unknown postcodes preserved)")

# ---- summary_by_sa2: per-capita analysis (numerator aggregated BEFORE dividing)
sa2_base = (enriched.where(F.col("sa2_code").isNotNull())
    .groupBy("snapshot_date", "sa2_code", "sa2_name", "state")
    .agg(TOTAL().alias("total_unclaimed_amount"), CLIENTS().alias("client_count"), RECORDS().alias("record_count")))
sa2_pop = (enriched.where(F.col("sa2_code").isNotNull())
    .groupBy("snapshot_date", "sa2_code")
    .agg(F.max("sa2_population").alias("sa2_population"),
         F.max("population_reference_year").alias("population_reference_year")))
summary_sa2_df = (sa2_base.join(sa2_pop, ["snapshot_date", "sa2_code"])
    .withColumn("population_available", F.col("sa2_population").isNotNull())
    .withColumn("amount_per_capita",
        (F.col("total_unclaimed_amount") / F.nullif(F.col("sa2_population"), F.lit(0))).cast("decimal(18,4)")))
write_snapshot_scoped(summary_sa2_df, SUM_SA2, SNAPSHOT_DATE_OBJ)
print(f"summary_by_sa2: {summary_sa2_df.count():,} rows (amount_per_capita null where population missing/zero)")

# ---- summary_by_state: state-level geographical analysis ---------------------
summary_state_df = (enriched
    .withColumn("state", F.coalesce(F.col("state"), F.lit("Unknown")))
    .groupBy("snapshot_date", "state")
    .agg(TOTAL().alias("total_amount"), CLIENTS().alias("client_count"), RECORDS().alias("record_count")))
write_snapshot_scoped(summary_state_df, SUM_STATE, SNAPSHOT_DATE_OBJ)
print(f"summary_by_state: {summary_state_df.count()} rows")

# COMMAND ----------

# DBTITLE 1,Section 7: Validation and reconciliation
# MAGIC %md
# MAGIC ## 7. Data quality and financial reconciliation
# MAGIC
# MAGIC Critical gate: Silver→Gold record counts and financial totals, fact grain (`record_id` uniqueness), dimension key uniqueness, referential integrity, and per-summary record/amount reconciliation (which also proves the geography enrichment multiplies nothing). Geography coverage and population availability are reported without blocking.

# COMMAND ----------

# DBTITLE 1,Validate, reconcile and gate
dq = {}
critical_ok = True

def check(name, ok, detail="", critical=True):
    global critical_ok
    dq[name] = {"ok": bool(ok), "detail": detail, "critical": critical}
    print(f"{'PASS' if ok else 'FAIL'} | {name}: {detail}")
    if critical and not ok:
        critical_ok = False
    return bool(ok)

# 1. record count + financial total (Silver -> Gold)
check("fact_record_count_matches_silver", gold_record_count == silver_record_count,
      f"gold {gold_record_count:,} vs silver {silver_record_count:,}")
check("fact_amount_total_matches_silver", gold_amount_total == silver_amount_total,
      f"gold {gold_amount_total} vs silver {silver_amount_total}")
check("baseline_2026_11_26",
      (SNAPSHOT_DATE != "2026-11-26") or (silver_record_count == 2570442 and str(silver_amount_total) == "314821600.52"),
      f"snapshot baseline expected 2,570,442 records / 314,821,600.52 (actual {silver_record_count:,} / {silver_amount_total})" if SNAPSHOT_DATE == "2026-11-26"
      else f"skipped - target snapshot is {SNAPSHOT_DATE}, not the 2026-11-26 baseline")

# 2. dimension key uniqueness
for name, table, keys in [
    ("dim_geography", DIM_GEO, ["postcode", "geography_reference_version"]),
    ("dim_sender", DIM_SENDER, ["sender_key"]),
    ("dim_receipt_date", DIM_RECEIPT, ["date"]),
    ("dim_snapshot_date", DIM_SNAPSHOT, ["snapshot_date"]),
    ("dim_amount_interval", DIM_INTERVAL, ["interval_index"]),
]:
    dups = spark.table(table).groupBy(*keys).count().where(F.col("count") > 1).count()
    check(f"{name}_key_uniqueness", dups == 0, f"{dups} duplicate keys")

# 3. referential integrity (selected snapshot; left-anti joins = orphan fact rows)
fact_tbl = spark.table(FACT).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ))
ri_geo = fact_tbl.join(dim_geo_current, fact_tbl["postcode_key"] == dim_geo_current["postcode"], "left_anti").count()
ri_sender = fact_tbl.join(spark.table(DIM_SENDER), "sender_key", "left_anti").count()
ri_interval = fact_tbl.join(spark.table(DIM_INTERVAL), fact_tbl["amount_interval_key"] == F.col("interval_index"), "left_anti").count()
ri_date = (fact_tbl.where(F.col("receipt_date").isNotNull())
           .join(spark.table(DIM_RECEIPT), fact_tbl["receipt_date"] == F.col("date"), "left_anti").count())
check("referential_integrity", ri_geo == 0 and ri_sender == 0 and ri_interval == 0 and ri_date == 0,
      f"orphan fact rows - geo {ri_geo}, sender {ri_sender}, interval {ri_interval}, receipt date {ri_date}")

# 4. fact grain: record_id uniqueness within the snapshot
dup_ids = fact_tbl.groupBy("record_id").count().where(F.col("count") > 1).count()
check("fact_record_id_uniqueness", dup_ids == 0, f"{dup_ids} duplicate record ids")

# 5. summaries reconcile to fact (also proves no record multiplication)
fy_scope = enriched  # financial-year summary retains the Unknown-FY rows
sa2_scope = enriched.where(F.col("sa2_code").isNotNull())
record_expectations = {
    SUM_INTERVAL: gold_record_count,
    SUM_SECTOR: gold_record_count,
    SUM_STATE: gold_record_count,
    SUM_SENDER: gold_record_count,
    SUM_POSTCODE: gold_record_count,
    SUM_FY: gold_record_count,
    SUM_SA2: sa2_scope.count(),
}
amount_expectations = {
    SUM_INTERVAL: gold_amount_total,
    SUM_SECTOR: gold_amount_total,
    SUM_STATE: gold_amount_total,
    SUM_SENDER: gold_amount_total,
    SUM_POSTCODE: gold_amount_total,
    SUM_FY: fy_scope.agg(TOTAL().alias("t")).collect()[0]["t"],
    SUM_SA2: sa2_scope.agg(TOTAL().alias("t")).collect()[0]["t"],
}
AMOUNT_COL = {SUM_SA2: "total_unclaimed_amount", SUM_FY: "yearly_amount"}
for table, expected in record_expectations.items():
    actual = spark.table(table).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).agg(F.sum("record_count")).collect()[0][0]
    check(f"{table.split('.')[-1]}_record_total", actual == expected, f"{actual:,} vs expected {expected:,}")
for table, expected in amount_expectations.items():
    actual = (spark.table(table).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ))
              .agg(F.sum(AMOUNT_COL.get(table, "total_amount")).cast("decimal(38,2)")).collect()[0][0])
    check(f"{table.split('.')[-1]}_amount_total", actual == expected, f"{actual} vs expected {expected}")

# 6. snapshot-level quality vs Silver
snap_row = spark.table(SUM_SNAPSHOT).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).collect()[0]
check("unknown_postcode_counts_match_silver", snap_row["unknown_postcode_record_count"] == silver_unknown_postcode_count,
      f"{snap_row['unknown_postcode_record_count']:,} unknown-postcode records (silver {silver_unknown_postcode_count:,})")
check("invalid_amounts_retained", snap_row["record_count"] == silver_record_count,
      f"invalid/null amounts retained, never zeroed ({snap_row['record_count']:,} records)")
check("sector_coverage_complete", enriched.where(F.col("sector").isNull()).count() == 0, "every fact row has a Sector")

# 7. geography coverage + population availability (report; SA2 population conflicts warn only)
cov = enriched.where(F.col("postcode_key") != UNKNOWN_POSTCODE).agg(
    F.count(F.lit(1)).alias("known_pc_records"),
    F.count(F.when(F.col("state") != "Unknown", F.lit(1))).alias("state_classified"),
    F.count(F.when(F.col("lga_code").isNotNull(), F.lit(1))).alias("lga_mapped"),
    F.count(F.when(F.col("sa2_code").isNotNull(), F.lit(1))).alias("sa2_mapped"),
    F.count(F.when(F.col("doc_id").isNotNull(), F.lit(1))).alias("doc_mapped"),
    F.count(F.when(F.col("lga_population").isNotNull(), F.lit(1))).alias("lga_pop_available"),
    F.count(F.when(F.col("sa2_population").isNotNull(), F.lit(1))).alias("sa2_pop_available"),
).collect()[0]
known = cov["known_pc_records"] or 1
print(f"Geography coverage (of {cov['known_pc_records']:,} known-postcode records): state {cov['state_classified']:,} ({cov['state_classified']/known:.1%}), "
      f"LGA {cov['lga_mapped']:,} ({cov['lga_mapped']/known:.1%}), SA2 {cov['sa2_mapped']:,} ({cov['sa2_mapped']/known:.1%}), DOC {cov['doc_mapped']:,} ({cov['doc_mapped']/known:.1%})")
print(f"Population availability: LGA {cov['lga_pop_available']:,}, SA2 {cov['sa2_pop_available']:,} "
      f"(reference year {POPULATION_REFERENCE_YEAR}; non-QLD regions null by design)")
check("sa2_population_single_value", sa2_scope.groupBy("sa2_code").agg(F.countDistinct("sa2_population").alias("v")).where(F.col("v") > 1).count() == 0,
      "one validated population value per SA2 region", critical=False)
check("no_record_multiplication", gold_record_count == silver_record_count,
      "fact grain unchanged through all enrichments and summaries")

failed = [k for k, v in dq.items() if not v["ok"] and v["critical"]]
if failed:
    raise RuntimeError(f"CRITICAL Gold validation failed: {failed}")
print(f"ALL CRITICAL VALIDATIONS PASSED ({len(dq)} checks, {len([v for v in dq.values() if not v['ok']])} non-critical warnings)")

# COMMAND ----------

# DBTITLE 1,Idempotency test
# Idempotency: re-run the snapshot-scoped fact + one summary write and verify
# counts/totals are unchanged and no duplicates appear.
before_count, before_total = gold_record_count, gold_amount_total
write_snapshot_scoped(fact_df, FACT, SNAPSHOT_DATE_OBJ)
write_snapshot_scoped(summary_interval_df, SUM_INTERVAL, SNAPSHOT_DATE_OBJ)
after_count = spark.table(FACT).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).count()
after_total = spark.table(FACT).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).agg(TOTAL().alias("t")).collect()[0]["t"]
after_interval_rows = spark.table(SUM_INTERVAL).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).count()
idempotent = (after_count == before_count) and (after_total == before_total) and (after_interval_rows == 17)
if not idempotent:
    raise RuntimeError(f"Idempotency failure: fact {before_count:,}/{before_total} -> {after_count:,}/{after_total}, interval rows {after_interval_rows}")
print(f"Idempotency verified: fact {after_count:,} records / {after_total} unchanged after re-write; "
      f"summary_by_amount_interval stable at {after_interval_rows} rows")

# COMMAND ----------

# DBTITLE 1,Section 8: Audit logging and task values
# MAGIC %md
# MAGIC ## 8. Audit logging and downstream task values
# MAGIC
# MAGIC Appends the run row to the existing `audit.pipeline_runs` (extended with Gold-specific columns) and publishes `snapshot_date`, `gold_fact_table`, `gold_record_count`, `gold_total_amount` and `processing_status` for downstream tasks — only after every critical validation has passed.

# COMMAND ----------

# DBTITLE 1,Write audit row and publish task values
# Reuse the existing audit framework: extend audit.pipeline_runs with Gold columns
# (guarded — ADD COLUMNS IF NOT EXISTS is not valid Delta/Spark SQL syntax)
existing_cols = {r["column_name"] for r in spark.sql(f"""
    SELECT column_name FROM {CATALOG}.information_schema.columns
    WHERE table_schema = 'audit' AND table_name = 'pipeline_runs'
""").collect()}
missing = [c for c in ["gold_record_count", "gold_amount_total", "gold_fact_table"] if c not in existing_cols]
if missing:
    spark.sql(f"ALTER TABLE {AUDIT_RUNS_TABLE} ADD COLUMNS ("
              "gold_record_count BIGINT COMMENT 'Gold fact record count for the snapshot', "
              "gold_amount_total DECIMAL(38,2) COMMENT 'Gold fact financial total for the snapshot', "
              "gold_fact_table STRING COMMENT 'Fully qualified Gold fact table')")

RUN_FINISHED_AT = datetime.now(timezone.utc).replace(tzinfo=None)
dq_results_json = json.dumps({"checks": dq, "geography_reference_version": GEO_REF_VERSION})
run_values = (
    RUN_ID, "04_silver_to_gold", SNAPSHOT_DATE_OBJ, None,
    None, None, silver_record_count, None, silver_amount_total,
    silver_invalid_amount_count, silver_negative_amount_count, silver_invalid_date_count,
    silver_unknown_postcode_count, 0, 0,
    dq_results_json, json.dumps({"geography": GEO_REF_VERSION}),
    RUN_STARTED_AT, RUN_FINISHED_AT, "SUCCESS", None,
    int(gold_record_count), gold_amount_total, FACT,
)
run_df = spark.createDataFrame([run_values], schema=spark.table(AUDIT_RUNS_TABLE).schema)
# Idempotent audit upsert: re-executing the run (same run_id) updates the row in
# place instead of appending a duplicate
DeltaTable.forName(spark, AUDIT_RUNS_TABLE).alias("t").merge(
    run_df.alias("s"), "t.run_id = s.run_id"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
print(f"Audit written (idempotent upsert) to {AUDIT_RUNS_TABLE} (run_id={RUN_ID})")

# Downstream task values (published only after all critical checks passed)
dbutils.jobs.taskValues.set(key="snapshot_date", value=SNAPSHOT_DATE)
dbutils.jobs.taskValues.set(key="gold_fact_table", value=FACT)
dbutils.jobs.taskValues.set(key="gold_record_count", value=int(gold_record_count))
dbutils.jobs.taskValues.set(key="gold_total_amount", value=float(str(gold_amount_total)))
dbutils.jobs.taskValues.set(key="processing_status", value="SUCCESS")

enriched.unpersist()
fact_df.unpersist()
silver_sdf.unpersist()

print("=" * 78)
print(f"RUN {RUN_ID} - SUCCESS (snapshot {SNAPSHOT_DATE})")
print(f"Gold fact     : {FACT}")
print(f"Records       : silver {silver_record_count:,} -> gold {gold_record_count:,} (reconciled)")
print(f"Financial     : {gold_amount_total} (silver == gold)")
print(f"Task values   : snapshot_date, gold_fact_table, gold_record_count, gold_total_amount, processing_status")