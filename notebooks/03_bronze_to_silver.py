# Databricks notebook source
# DBTITLE 1,03 — Bronze to Silver ETL: QLD Unclaimed Money
# MAGIC %md
# MAGIC # 03 — Bronze to Silver ETL: QLD Unclaimed Money
# MAGIC
# MAGIC Ingests the latest manifest-validated government CSV snapshot and the recovered Power BI reference exports into the Bronze layer, then applies the original Power BI report logic (typed casts, postcode normalisation, amount bands, sender-sector classification) to build the Silver layer, with data-quality reconciliation, audit logging and downstream task values.

# COMMAND ----------

# DBTITLE 1,Install openpyxl for Excel reference loading
# MAGIC %pip install openpyxl

# COMMAND ----------

# DBTITLE 1,Section 1: Configuration
# MAGIC %md
# MAGIC ## 1. Configuration and runtime parameters
# MAGIC
# MAGIC Parameters come from notebook widgets so the notebook supports both **standalone manual execution** (parameters optional — the latest `SUCCESS`-validated manifest is auto-selected) and **job execution** (the upstream `api_ingestion` task passes `snapshot_date`, `snapshot_file` and `manifest_path`). All business rules replicated from the original Power BI report are defined here as explicit, reviewable configuration.

# COMMAND ----------

# DBTITLE 1,Configuration and runtime parameters
import json, os, re, uuid, hashlib
import csv as csv_module
from datetime import datetime, timezone, date

import pandas as pd
import pyspark.sql.functions as F

# ---------------------------------------------------------------------------
# Widget parameters (job task or manual run)
# ---------------------------------------------------------------------------
dbutils.widgets.text("snapshot_date", "", "Snapshot date YYYY-MM-DD (blank = latest SUCCESS manifest)")
dbutils.widgets.text("snapshot_file", "", "Optional explicit CSV snapshot path override")
dbutils.widgets.text("manifest_path", "", "Optional explicit manifest JSON path override")
dbutils.widgets.dropdown("reprocess_reference", "false", ["false", "true"], "Re-ingest reference files even if checksum unchanged")

PARAM_SNAPSHOT_DATE = dbutils.widgets.get("snapshot_date").strip()
PARAM_SNAPSHOT_FILE = dbutils.widgets.get("snapshot_file").strip()
PARAM_MANIFEST_PATH = dbutils.widgets.get("manifest_path").strip()
PARAM_REPROCESS_REF  = dbutils.widgets.get("reprocess_reference").strip().lower() == "true"

# ---------------------------------------------------------------------------
# Locations and table names
# ---------------------------------------------------------------------------
CATALOG  = "qld_unclaimed_money"
RAW_PATH = f"/Volumes/{CATALOG}/raw/source_files/unclaimed_money"
LOG_PATH = f"/Volumes/{CATALOG}/raw/source_files/logs"
REF_PATH = f"/Volumes/{CATALOG}/raw/source_files/reference"

BRONZE_SNAPSHOT_TABLE = f"{CATALOG}.bronze.unclaimed_money_snapshots"
SILVER_MAIN_TABLE     = f"{CATALOG}.silver.unclaimed_money_clean"
SENDER_SECTOR_TABLE   = f"{CATALOG}.silver.sender_with_sector"
AUDIT_RUNS_TABLE      = f"{CATALOG}.audit.pipeline_runs"
AUDIT_REF_TABLE       = f"{CATALOG}.audit.reference_versions"

# Recovered Power BI reference exports -> bronze tables (fully qualified:
# saveAsTable with an unqualified name would write to the session default schema)
REFERENCE_FILES = {
    f"{CATALOG}.bronze.doc_mapping_raw":     "Data.xlsx",
    f"{CATALOG}.bronze.postcode_to_lga_raw": "postcode_to_lga_filtered.xlsx",
    f"{CATALOG}.bronze.lga_population_raw":  "Queensland.xlsx",
    f"{CATALOG}.bronze.postcode_to_sa2_raw": "SA2.xlsx",
    f"{CATALOG}.bronze.sa2_population_raw":  "SA2_population.xlsx",
    f"{CATALOG}.bronze.years_raw":            "Years.xlsx",
    f"{CATALOG}.bronze.financial_years_raw": "FinancialYears.xlsx",
}
SILVER_REFERENCE_TABLES = {
    "doc_mapping_raw":     f"{CATALOG}.silver.doc_mapping",
    "postcode_to_lga_raw": f"{CATALOG}.silver.postcode_to_lga",
    "lga_population_raw":  f"{CATALOG}.silver.lga_population",
    "postcode_to_sa2_raw": f"{CATALOG}.silver.postcode_to_sa2",
    "sa2_population_raw":  f"{CATALOG}.silver.sa2_population",
    "years_raw":            f"{CATALOG}.silver.years",
    "financial_years_raw": f"{CATALOG}.silver.financial_years",
}

AMOUNT_DECIMAL_TYPE = "DECIMAL(14,2)"

# Original Power BI amount bands: (inclusive upper bound, label, 1-based sort index)
AMOUNT_INTERVALS = [
    (1,      "0-1",             1),
    (5,      "1-5",             2),
    (10,     "5-10",            3),
    (25,     "10-25",           4),
    (50,     "25-50",           5),
    (100,    "50-100",          6),
    (250,    "100-250",         7),
    (500,    "250-500",         8),
    (1000,   "500-1,000",       9),
    (2500,   "1,000-2,500",    10),
    (5000,   "2,500-5,000",    11),
    (10000,  "5,000-10,000",   12),
    (25000,  "10,000-25,000",  13),
    (50000,  "25,000-50,000",  14),
    (100000, "50,000-100,000", 15),
]
AMOUNT_INTERVAL_OVERFLOW = (">100,000", 16)

# Original Power BI sender-sector keyword mapping, in original priority order.
# First sector whose keyword appears anywhere (case-insensitive substring) in
# SenderName wins; null/blank senders -> Others (no evidence for a known sector).
SECTOR_RULES = [
    ("Estate of Deceased",     ["decd", "deceased", "estate of", "executor", "late"]),
    ("Government",             ["gov", "government", "council", "department", "minister", "bureau", "authority", "australia"]),
    ("Energy & Utilities",     ["energy", "utility", "power", "electric", "gas", "water", "oil", "petroleum", "telstra", "agl"]),
    ("Insurance",              ["insurance", "insure", "life", "cover", "mutual", "medibank", "bupa", "nib"]),
    ("University",             ["university", "college", "tafe", "academy", "school", "institute of technology"]),
    ("Gaming",                 ["casino", "gaming", "bet", "tab", "wager", "lottery", "pokies"]),
    ("Legal Firm",             ["law", "legal", "solicitor", "attorney", "barrister", "court", "trust", "justice", "firm"]),
    ("Real Estate & Property", ["realty", "estate", "property", "lj hooker", "ray white", "remax", "elders", "harcourts", "prdnationwide"]),
    ("Local Business",         ["smith", "john", "australian", "services", "pty", "group", "pl", "enterprises", "solutions"]),
]
SECTOR_DEFAULT = "Others"

# Columns expected from the government datastore dump
REQUIRED_CSV_COLUMNS = ["_id", "ClientId_ActNo", "Owner", "Amount", "SenderName", "DateRec", "PCode"]

RUN_ID         = str(uuid.uuid4())
RUN_STARTED_AT = datetime.now(timezone.utc).replace(tzinfo=None)  # naive UTC for Delta timestamps

print(f"Run ID: {RUN_ID}")
print(f"Parameters: snapshot_date={PARAM_SNAPSHOT_DATE or '<auto>'}, "
      f"snapshot_file={PARAM_SNAPSHOT_FILE or '<auto>'}, manifest_path={PARAM_MANIFEST_PATH or '<auto>'}, "
      f"reprocess_reference={PARAM_REPROCESS_REF}")

# COMMAND ----------

# DBTITLE 1,Helper functions
def sha256_of_file(path, chunk_size=8 * 1024 * 1024):
    """Stream a UC-volume file through SHA-256 (driver-side integrity check only)."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            h.update(chunk)
    return h.hexdigest()


def load_manifests():
    """All ingestion manifests written by 02_api_ingestion, oldest first."""
    manifests = []
    for fn in sorted(os.listdir(LOG_PATH)):
        if fn.endswith(".json"):
            with open(os.path.join(LOG_PATH, fn), encoding="utf-8") as f:
                m = json.load(f)
            m["_manifest_file"] = fn
            manifests.append(m)
    return manifests


def resolve_snapshot():
    """Resolve the manifest for this run.

    Priority: explicit manifest_path parameter > snapshot_date parameter
    (matched against manifests) > latest snapshot_date with status SUCCESS.
    The manifest is the authoritative metadata record for the snapshot.
    """
    if PARAM_MANIFEST_PATH:
        with open(PARAM_MANIFEST_PATH, encoding="utf-8") as f:
            manifest = json.load(f)
        manifest["_manifest_file"] = os.path.basename(PARAM_MANIFEST_PATH)
        source = "explicit manifest_path parameter"
    else:
        candidates = load_manifests()
        if PARAM_SNAPSHOT_DATE:
            candidates = [m for m in candidates if m.get("snapshot_date") == PARAM_SNAPSHOT_DATE]
            if not candidates:
                raise ValueError(f"No manifest found for snapshot_date={PARAM_SNAPSHOT_DATE}")
            if any(m.get("status") != "SUCCESS" for m in candidates):
                raise ValueError(f"Manifest(s) for {PARAM_SNAPSHOT_DATE} are not SUCCESS - refusing to process")
            manifest = max(candidates, key=lambda m: m["ingested_at"])
            source = "snapshot_date parameter"
        else:
            candidates = [m for m in candidates if m.get("status") == "SUCCESS"]
            if not candidates:
                raise ValueError("No SUCCESS manifest found - run 02_api_ingestion first")
            manifest = max(candidates, key=lambda m: (m["snapshot_date"], m["ingested_at"]))
            source = "latest SUCCESS manifest"
    return manifest, source


def normalize_colname(name, idx):
    """Delta-safe normalised column name: '%' -> percent, leading digits -> '_' prefix."""
    n = str(name).strip()
    if n == "%":
        return "percent"
    n = re.sub(r"[^0-9A-Za-z]+", "_", n).strip("_").lower()
    if not n:
        n = f"col_{idx}"
    if n[0].isdigit():
        n = "_" + n
    return n


def table_exists(name):
    return spark.catalog.tableExists(name)

print("Helper functions defined.")

# COMMAND ----------

# DBTITLE 1,Section 2: Input inspection
# MAGIC %md
# MAGIC ## 2. Input inspection
# MAGIC
# MAGIC The ingestion manifest written by `02_api_ingestion` is the authoritative metadata record for each snapshot. This section resolves the target snapshot (explicit parameters first, otherwise the latest `SUCCESS` manifest), then validates the snapshot file's existence, byte size and SHA-256 checksum against the manifest before any processing starts, and confirms the CSV carries the expected government datastore columns.

# COMMAND ----------

# DBTITLE 1,Resolve and validate snapshot manifest
manifest, RESOLUTION_SOURCE = resolve_snapshot()

SNAPSHOT_DATE = manifest["snapshot_date"]
SNAPSHOT_DATE_OBJ = date.fromisoformat(SNAPSHOT_DATE)

# CSV location: the manifest is authoritative. The upstream snapshot_file task
# value is a bare file name (not a path), so it is used for a consistency check
# only - the resolved csv_path always comes from the manifest's file_path.
if PARAM_SNAPSHOT_FILE and PARAM_SNAPSHOT_FILE != manifest["file_name"]:
    if PARAM_SNAPSHOT_FILE.startswith("/"):
        csv_path = PARAM_SNAPSHOT_FILE
    else:
        raise ValueError(
            f"snapshot_file parameter '{PARAM_SNAPSHOT_FILE}' does not match "
            f"manifest file_name '{manifest['file_name']}'"
        )
else:
    csv_path = manifest["file_path"]

# --- critical input validation (fails the task immediately if broken) ------
if manifest.get("status") != "SUCCESS":
    raise ValueError(f"Manifest status is {manifest.get('status')} - refusing to process")

if not os.path.exists(csv_path):
    raise FileNotFoundError(f"Snapshot file not found: {csv_path}")

actual_size = os.path.getsize(csv_path)
if actual_size != manifest["file_size_bytes"]:
    raise ValueError(f"Snapshot size {actual_size} != manifest size {manifest['file_size_bytes']}")

actual_sha = sha256_of_file(csv_path)
if actual_sha != manifest["sha256"]:
    raise ValueError(f"Snapshot checksum mismatch: {actual_sha} != {manifest['sha256']}")

print(f"Snapshot resolved via: {RESOLUTION_SOURCE}")
print(json.dumps({k: v for k, v in manifest.items() if not k.startswith("_")}, indent=2))
print(f"Verified against manifest: file exists, {actual_size:,} bytes, sha256={actual_sha[:16]}...")

# COMMAND ----------

# DBTITLE 1,Inspect CSV header and validate required columns
with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
    CSV_COLUMNS = [c.lstrip("\ufeff").strip() for c in next(csv_module.reader(f))]

MISSING_CSV_COLUMNS = [c for c in REQUIRED_CSV_COLUMNS if c not in CSV_COLUMNS]
if MISSING_CSV_COLUMNS:
    raise ValueError(f"Snapshot is missing required columns: {MISSING_CSV_COLUMNS}")

print(f"CSV columns ({len(CSV_COLUMNS)}): {CSV_COLUMNS}")
print(f"Required columns present: {not MISSING_CSV_COLUMNS} (source _id available: {'_id' in CSV_COLUMNS})")

# COMMAND ----------

# DBTITLE 1,Section 3: Bronze snapshot ingestion
# MAGIC %md
# MAGIC ## 3. Bronze snapshot ingestion
# MAGIC
# MAGIC The full CSV snapshot is read with PySpark and an explicit all-string schema, so every source value is preserved exactly as delivered — typed casting happens (and is measured) in Silver. Bronze adds snapshot lineage columns (snapshot date, ingestion timestamp, source file, resource id, checksum, source last-modified).
# MAGIC
# MAGIC **Idempotency:** `mode("overwrite")` + `replaceWhere snapshot_date = <date>` performs an atomic snapshot-scoped replacement — rerunning the same date can never duplicate rows, and a new date only adds its own partition.

# COMMAND ----------

# DBTITLE 1,Bronze snapshot ingestion functions
from pyspark.sql.types import StructType, StructField, StringType


def read_snapshot_csv(path, columns):
    """Read the full CSV snapshot with an explicit all-string schema (source values preserved)."""
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    return (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(path)
    )


def ingest_snapshot_to_bronze(m, path):
    """Atomically (re)load one snapshot into the Bronze Delta table.

    Idempotent by construction: overwrite + replaceWhere replaces only the
    rows of this snapshot_date, so a rerun for the same date cannot duplicate
    data and a new date only adds its own partition.
    """
    raw_df = read_snapshot_csv(path, CSV_COLUMNS)
    source_count = raw_df.count()

    bronze_df = (
        raw_df
        .withColumn("snapshot_date",       F.lit(m["snapshot_date"]).cast("date"))
        .withColumn("ingested_at",        F.lit(m["ingested_at"]).cast("timestamp"))
        .withColumn("source_file",        F.lit(m["file_name"]))
        .withColumn("source_resource_id", F.lit(m["resource_id"]))
        .withColumn("source_checksum",    F.lit(m["sha256"]))
        .withColumn("source_last_modified", F.lit(m["source_last_modified"]).cast("timestamp"))
        .withColumn("bronze_ingested_at", F.current_timestamp())
    )

    predicate = f"snapshot_date = DATE '{m['snapshot_date']}'"
    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .partitionBy("snapshot_date")
        .saveAsTable(BRONZE_SNAPSHOT_TABLE)
    )

    bronze_count = (
        spark.table(BRONZE_SNAPSHOT_TABLE)
        .where(F.col("snapshot_date") == F.lit(m["snapshot_date"]).cast("date"))
        .count()
    )
    if bronze_count != source_count:
        raise ValueError(f"Bronze count {bronze_count} != source count {source_count} - ingestion incomplete")
    return source_count, bronze_count


print("Bronze snapshot ingestion functions defined.")

# COMMAND ----------

# DBTITLE 1,Execute Bronze snapshot ingestion
source_record_count, bronze_record_count = ingest_snapshot_to_bronze(manifest, csv_path)

# Persist the snapshot-scoped bronze partition for reuse by Silver and DQ sections
bronze_partition_df = (
    spark.table(BRONZE_SNAPSHOT_TABLE)
    .where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ))
)
bronze_partition_df.persist()

print(f"Snapshot {SNAPSHOT_DATE}: source rows = {source_record_count:,}, "
      f"bronze rows = {bronze_record_count:,} (all source rows preserved, zero loss)")

# COMMAND ----------

# DBTITLE 1,Section 4: Bronze reference ingestion
# MAGIC %md
# MAGIC ## 4. Bronze reference ingestion
# MAGIC
# MAGIC > **Provenance note:** the seven reference files under `.../reference/` are *recovered* reference datasets — final tables exported from the original Power BI Power Query solution — not original government raw files. Inspection confirmed they already contain promoted headers, filtered rows, cleaned values and converted types, so **no header promotion or row skipping is applied here**. Their recovered nature is recorded in the Bronze lineage columns (`source_file`, `source_sheet`, `source_checksum`, `ingested_at`) and in `audit.reference_versions`.
# MAGIC
# MAGIC The files are small, so they are loaded with pandas + openpyxl, then converted to Spark DataFrames. Unsupported column names are normalised for Delta (original → normalised mapping recorded), and fully-empty Excel export artefact columns are dropped. Unchanged files (same SHA-256 as the stored version) are skipped, making reruns idempotent. The source Excel files are never modified, deleted or overwritten.

# COMMAND ----------

# DBTITLE 1,Reference ingestion functions
def load_reference_excel(file_name):
    """Load a recovered Power BI reference export.

    Inspection confirmed all reference files already contain promoted headers
    and cleaned values (they are final Power Query outputs), so NO header
    promotion or row skipping is applied - only:
      * recording of the original -> normalised column mapping,
      * dropping columns that are entirely empty (Excel export artefacts).
    """
    path = os.path.join(REF_PATH, file_name)
    sheet_name = pd.ExcelFile(path).sheet_names[0]
    pdf = pd.read_excel(path, sheet_name=sheet_name)
    mapping, renamed = {}, []
    for i, c in enumerate(pdf.columns):
        nc = normalize_colname(c, i)
        if nc != str(c):
            mapping[str(c)] = nc
        renamed.append(nc)
    pdf.columns = renamed
    empty_cols = [c for c in pdf.columns if pdf[c].isna().all()]
    pdf = pdf.drop(columns=empty_cols)
    return pdf, sheet_name, mapping, empty_cols


def bronze_reference_checksum(table):
    """Checksum of the version most recently stored in a bronze reference table."""
    if not table_exists(table):
        return None
    rows = spark.sql(f"SELECT source_checksum FROM {table} ORDER BY ingested_at DESC LIMIT 1").collect()
    return rows[0][0] if rows else None


def ingest_reference_to_bronze(bronze_table, file_name):
    """Idempotent bronze load for one recovered reference file.

    Unchanged files (same SHA-256 as the stored version) are skipped unless
    reprocess_reference=true; changed files atomically replace the previous
    bronze version (full overwrite - reference dimensions are complete
    snapshots, not event streams; history is preserved in audit.reference_versions).
    """
    path = os.path.join(REF_PATH, file_name)
    checksum = sha256_of_file(path)
    previous = bronze_reference_checksum(bronze_table)
    if previous == checksum and not PARAM_REPROCESS_REF:
        return {"file": file_name, "table": bronze_table, "checksum": checksum,
                "status": "SKIPPED_UNCHANGED", "rows": None, "mapping": None,
                "empty_cols": None, "sheet": None}

    pdf, sheet_name, mapping, empty_cols = load_reference_excel(file_name)
    sdf = spark.createDataFrame(pdf)
    sdf = (
        sdf
        .withColumn("source_file",     F.lit(file_name))
        .withColumn("source_sheet",    F.lit(sheet_name))
        .withColumn("source_checksum", F.lit(checksum))
        .withColumn("ingested_at",     F.current_timestamp())
    )
    sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(bronze_table)
    rows = spark.table(bronze_table).count()
    return {"file": file_name, "table": bronze_table, "checksum": checksum,
            "status": "INGESTED", "rows": rows, "mapping": mapping,
            "empty_cols": empty_cols, "sheet": sheet_name}


print("Reference ingestion functions defined.")

# COMMAND ----------

# DBTITLE 1,Execute reference ingestion to Bronze
reference_results = {}
for bronze_table, file_name in REFERENCE_FILES.items():
    reference_results[bronze_table] = ingest_reference_to_bronze(bronze_table, file_name)
    r = reference_results[bronze_table]
    print(f"{file_name:34s} -> {bronze_table:52s} {r['status']:20s} rows={r['rows']}")
    if r["mapping"]:
        print(f"    column mapping: {json.dumps(r['mapping'])}")
    if r["empty_cols"]:
        print(f"    dropped fully-empty export artefact columns: {r['empty_cols']}")

# COMMAND ----------

# DBTITLE 1,Section 5: Silver Unclaimed Money transformation
# MAGIC %md
# MAGIC ## 5. Silver Unclaimed Money transformation
# MAGIC
# MAGIC Applies the original Power BI report logic to the Bronze snapshot:
# MAGIC
# MAGIC * `Amount` → `DECIMAL(14,2)` via `try_cast` — invalid values become null and are counted, never silently zero
# MAGIC * `DateRec` → timestamp; `Year` / `Month` derived (null for unparseable dates)
# MAGIC * `Postcode`: original Power BI rule `PCode = 0 → 'Unknown'`, extended (and documented) to null/blank/all-zero/non-numeric → `'Unknown'`; 1–3-digit numerics are zero-padded to 4 digits (Excel-stored postcodes lose leading zeros). Raw `PCode` is preserved alongside.
# MAGIC * `Amount_Interval` / `Interval_Index`: the original ordered amount bands, inclusive upper bounds (unbounded `>100,000` overflow band, index 16)
# MAGIC * `LineAmount` mirrors `Amount` (Power BI parity)
# MAGIC * `Sector`: original keyword classification — case-insensitive substring, first matching rule wins; null/blank senders → `'Others'` (no evidence to attribute a known sector)
# MAGIC
# MAGIC Written with the same snapshot-scoped `replaceWhere` pattern as Bronze, partitioned by snapshot date.

# COMMAND ----------

# DBTITLE 1,Silver transformation functions
def sector_expr():
    """Original Power BI sender-sector logic; first matching rule wins."""
    sender = F.lower(F.trim(F.col("SenderName")))
    # null/blank senders cannot be attributed to a known sector without evidence
    sector = F.when(sender.isNull() | (sender == ""), F.lit(SECTOR_DEFAULT))
    for sector_name, keywords in SECTOR_RULES:
        cond = None
        for kw in keywords:
            c = sender.contains(kw)
            cond = c if cond is None else (cond | c)
        sector = sector.when(cond, F.lit(sector_name))
    return sector.otherwise(F.lit(SECTOR_DEFAULT))


def amount_interval_exprs(amount):
    """Original Power BI amount bands (inclusive upper bounds, ordered when chain)."""
    label = F.when(amount.isNull(), F.lit(None).cast("string"))
    idx = F.when(amount.isNull(), F.lit(None).cast("int"))
    for ub, text, i in AMOUNT_INTERVALS:
        label = label.when(amount <= F.lit(ub), F.lit(text))
        idx = idx.when(amount <= F.lit(ub), F.lit(i))
    return (
        label.otherwise(F.lit(AMOUNT_INTERVAL_OVERFLOW[0])),
        idx.otherwise(F.lit(AMOUNT_INTERVAL_OVERFLOW[1])),
    )


def postcode_expr():
    """Postcode normalisation.

    Original Power BI rule: PCode = 0 -> 'Unknown'. Extended here, and
    documented, to cover the same intent for other non-usable values:
    null/blank/all-zero/non-numeric -> 'Unknown'; 1-3 digit numerics are
    zero-padded to 4 digits (leading zeros are lost when Excel stores
    postcodes as numbers). The raw PCode is preserved alongside.
    """
    pc = F.trim(F.col("PCode"))
    return (
        F.when(
            pc.isNull() | (pc == "") | pc.rlike(r"^0*$") | ~pc.rlike(r"^\d{1,4}$"),
            F.lit("Unknown"),
        ).otherwise(F.lpad(pc, 4, "0"))
    )


def build_silver_snapshot(bronze_df):
    """Typed, validated Silver projection of one Bronze snapshot partition."""
    amount = F.expr(f"try_cast(trim(Amount) AS {AMOUNT_DECIMAL_TYPE})")
    date_ts = F.expr("try_cast(trim(DateRec) AS TIMESTAMP)")
    interval_label, interval_index = amount_interval_exprs(amount)
    return bronze_df.select(
        F.col("ClientId_ActNo"),
        F.col("Owner"),
        amount.alias("Amount"),
        F.col("SenderName"),
        date_ts.alias("DateRec"),
        F.year(date_ts).alias("Year"),
        F.month(date_ts).alias("Month"),
        interval_label.alias("Amount_Interval"),
        interval_index.alias("Interval_Index"),
        F.trim(F.col("PCode")).alias("PCode"),
        postcode_expr().alias("Postcode"),
        amount.alias("LineAmount"),  # identical to Amount: retained for Power BI parity
        sector_expr().alias("Sector"),
        F.col("snapshot_date"),
    )


def write_silver_snapshot(silver_df):
    """Snapshot-scoped atomic replace of the Silver partition (idempotent)."""
    predicate = f"snapshot_date = DATE '{SNAPSHOT_DATE}'"
    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .partitionBy("snapshot_date")
        .saveAsTable(SILVER_MAIN_TABLE)
    )


print("Silver transformation functions defined.")

# COMMAND ----------

# DBTITLE 1,Execute Silver transformation
# Build the Silver projection once and persist it: the same in-memory result is
# reused for the table write and all data-quality aggregations (avoids repeated
# full scans of the 2.5M-record dataset).
silver_sdf = build_silver_snapshot(bronze_partition_df)
silver_sdf.persist()

write_silver_snapshot(silver_sdf)

silver_record_count = (
    spark.table(SILVER_MAIN_TABLE)
    .where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ))
    .count()
)
print(f"Silver rows for {SNAPSHOT_DATE}: {silver_record_count:,} "
      f"(bronze: {bronze_record_count:,} - all records retained, no loss)")

# COMMAND ----------

# DBTITLE 1,Section 6: Silver reference transformation
# MAGIC %md
# MAGIC ## 6. Silver reference transformation
# MAGIC
# MAGIC Recovered Power BI reference tables are typed and normalised:
# MAGIC
# MAGIC * duplicate `POSTCODE.1` columns dropped after runtime identity verification (they were 100% identical to `POSTCODE` in inspection; re-verified on every run)
# MAGIC * numeric codes cast to fixed-width strings (`lpad`) so leading zeros survive (Excel-stored codes lose them)
# MAGIC * `Queensland.xlsx` / `SA2_population.xlsx`: the `no.`, `no._2/…` column meanings were **confirmed arithmetically** (population change = natural increase + net internal + net overseas migration, and `%` matches change ÷ base) before semantic renaming; unconfirmed names are preserved as-is
# MAGIC * rows with missing key codes (e.g. total rows without an LGA/SA2 code) are excluded and the count reported
# MAGIC * the population reference year (2022–23 ABS ERP) is retained as an explicit column — these figures are *not* current-year values
# MAGIC
# MAGIC All silver reference tables are full-refresh overwrites (complete snapshots; deterministic from bronze, hence idempotent).

# COMMAND ----------

# DBTITLE 1,Silver reference transformations and writes
def int_to_str(colname):
    return F.col(colname).cast("int").cast("string")


# ---- doc_mapping (Data.xlsx) ------------------------------------------------
src = spark.table(f"{CATALOG}.bronze.doc_mapping_raw")
doc_ratio_le_50 = src.where(F.col("ratio") <= 50).count()
doc_invalid_pc = src.where(~F.col("postcode").cast("int").between(1, 9999)).count()
# original Power Query filters, already applied upstream in this recovered file;
# re-applied here with the excluded counts reported (both expected 0)
doc_mapping_s = (
    src.where((F.col("ratio") > 50) & F.col("postcode").cast("int").between(1, 9999))
    .select(
        F.col("doc_id"),
        F.col("doc"),
        F.lpad(int_to_str("postcode"), 4, "0").alias("postcode"),
        F.col("ratio").cast("decimal(10,6)").alias("ratio"),
    )
)

# ---- postcode_to_lga ---------------------------------------------------------
src = spark.table(f"{CATALOG}.bronze.postcode_to_lga_raw")
# POSTCODE.1 is a duplicate of POSTCODE in the recovered export; verify identity,
# then drop it in Silver (both are preserved in Bronze).
p2l_dup_mismatch = src.where(F.col("postcode") != F.col("postcode_1")).count()
if p2l_dup_mismatch > 0:
    raise ValueError(f"postcode_to_lga: POSTCODE.1 differs from POSTCODE in {p2l_dup_mismatch} rows")
postcode_to_lga_s = src.select(
    F.lpad(int_to_str("postcode"), 4, "0").alias("postcode"),
    F.lpad(int_to_str("lga_code_2011"), 5, "0").alias("lga_code_2011"),
    F.col("lga_name_2011"),
    F.col("ratio").cast("decimal(10,6)").alias("ratio"),
    F.col("percentage").cast("decimal(10,6)").alias("percentage"),
    F.col("popoulation").cast("long").alias("lga_population"),  # source typo corrected, documented
)

# ---- lga_population (Queensland.xlsx) ----------------------------------------
src = spark.table(f"{CATALOG}.bronze.lga_population_raw")
lga_excluded_rows = src.where(F.col("lga_code").isNull()).count()
# 'no' = 2022 population (confirmed: 2023 - no = no_2 and percent = no_2/no * 100)
# no_3/no_4/no_5 = natural increase / net internal / net overseas migration
# (confirmed: no_2 = no_3 + no_4 + no_5 across all rows)
lga_population_s = (
    src.where(F.col("lga_code").isNotNull())
    .select(
        int_to_str("lga_code").alias("lga_code"),
        F.col("local_government_area").alias("lga_name"),
        F.col("no").cast("long").alias("population_2022"),
        F.col("_2023").cast("long").alias("population_2023"),
        F.col("no_2").cast("long").alias("population_change"),
        F.col("percent").cast("decimal(10,4)").alias("population_change_pct"),
        F.col("no_3").cast("long").alias("natural_increase"),
        F.col("no_4").cast("long").alias("net_internal_migration"),
        F.col("no_5").cast("long").alias("net_overseas_migration"),
        F.col("km2").cast("decimal(12,4)").alias("area_km2"),
        F.col("persons_km2").cast("decimal(12,4)").alias("population_density_per_km2"),
        F.lit(2023).alias("population_reference_year"),
    )
)

# ---- postcode_to_sa2 ---------------------------------------------------------
src = spark.table(f"{CATALOG}.bronze.postcode_to_sa2_raw")
p2s_dup_mismatch = src.where(F.col("postcode") != F.col("postcode_1")).count()
if p2s_dup_mismatch > 0:
    raise ValueError(f"postcode_to_sa2: POSTCODE.1 differs from POSTCODE in {p2s_dup_mismatch} rows")
postcode_to_sa2_s = src.select(
    F.lpad(int_to_str("postcode"), 4, "0").alias("postcode"),
    F.lpad(int_to_str("sa2_maincode_2011"), 9, "0").alias("sa2_maincode_2011"),
    F.col("sa2_name_2011"),
    F.col("ratio").cast("decimal(10,6)").alias("ratio"),
    F.col("percentage").cast("decimal(10,6)").alias("percentage"),
    F.col("sa2_population").cast("long").alias("sa2_population"),
)

# ---- sa2_population ----------------------------------------------------------
src = spark.table(f"{CATALOG}.bronze.sa2_population_raw")
sa2_excluded_rows = src.where(F.col("sa2_code").isNull()).count()
# same confirmed column semantics as lga_population (no/no_1/no_2/no_3 shifted
# by position because 2022/2023 occupy the first change columns here)
sa2_population_s = (
    src.where(F.col("sa2_code").isNotNull())
    .select(
        F.col("gccsa_code"),
        F.col("gccsa_name"),
        int_to_str("sa4_code").alias("sa4_code"),
        F.col("sa4_name"),
        int_to_str("sa3_code").alias("sa3_code"),
        F.col("sa3_name"),
        F.lpad(int_to_str("sa2_code"), 9, "0").alias("sa2_code"),
        F.col("sa2_name"),
        F.col("_2022").cast("long").alias("population_2022"),
        F.col("_2023").cast("long").alias("population_2023"),
        F.col("no").cast("long").alias("population_change"),
        F.col("percent").cast("decimal(10,4)").alias("population_change_pct"),
        F.col("no_1").cast("long").alias("natural_increase"),
        F.col("no_2").cast("long").alias("net_internal_migration"),
        F.col("no_3").cast("long").alias("net_overseas_migration"),
        F.col("km2").cast("decimal(12,4)").alias("area_km2"),
        F.col("persons_km2").cast("decimal(12,4)").alias("population_density_per_km2"),
        F.lit(2023).alias("population_reference_year"),
    )
)

# ---- years / financial_years --------------------------------------------------
years_s = spark.table(f"{CATALOG}.bronze.years_raw").select(
    F.col("years").cast("int").alias("year")
)
financial_years_s = spark.table(f"{CATALOG}.bronze.financial_years_raw").select(
    F.col("value").cast("int").alias("value"),
    F.col("financial_year"),
)

# ---- write all silver reference tables ----------------------------------------
SILVER_REFERENCE_FRAMES = {
    "doc_mapping_raw":     doc_mapping_s,
    "postcode_to_lga_raw": postcode_to_lga_s,
    "lga_population_raw":  lga_population_s,
    "postcode_to_sa2_raw": postcode_to_sa2_s,
    "sa2_population_raw":  sa2_population_s,
    "years_raw":            years_s,
    "financial_years_raw": financial_years_s,
}
for bronze_key, sdf in SILVER_REFERENCE_FRAMES.items():
    tbl = SILVER_REFERENCE_TABLES[bronze_key]
    sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl)
    print(f"{tbl:55s} rows={spark.table(tbl).count():,}")

print(f"doc_mapping: rows with ratio<=50 excluded: {doc_ratio_le_50}, invalid postcodes excluded: {doc_invalid_pc}")
print(f"lga_population: rows without LGA code excluded: {lga_excluded_rows}")
print(f"sa2_population: rows without SA2 code excluded: {sa2_excluded_rows}")

# COMMAND ----------

# DBTITLE 1,Section 7: Sender sector mapping
# MAGIC %md
# MAGIC ## 7. Sender sector mapping
# MAGIC
# MAGIC `silver.sender_with_sector` is rebuilt deterministically from Silver: every distinct `SenderName` with its classified `Sector`, first/last seen snapshot date and record count. Sector assignment is a pure function of `SenderName`, so each sender maps to exactly one sector — validated after every rebuild. (The original solution's manual CSV overrides are not applicable to this automated rebuild.)

# COMMAND ----------

# DBTITLE 1,Build and validate sender_with_sector
sender_sector_df = (
    spark.table(SILVER_MAIN_TABLE)
    .groupBy("SenderName", "Sector")
    .agg(
        F.min("snapshot_date").alias("first_seen_snapshot_date"),
        F.max("snapshot_date").alias("last_seen_snapshot_date"),
        F.count(F.lit(1)).alias("record_count"),
    )
)
sender_sector_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SENDER_SECTOR_TABLE)

# validation: sector assignment is deterministic per sender, so no sender may
# appear under more than one sector
sender_sector_count = spark.table(SENDER_SECTOR_TABLE).count()
multi_sector_senders = (
    spark.table(SENDER_SECTOR_TABLE)
    .groupBy("SenderName").agg(F.count(F.lit(1)).alias("n"))
    .where(F.col("n") > 1)
    .count()
)
if multi_sector_senders > 0:
    raise ValueError(f"{multi_sector_senders} senders map to more than one sector")

print(f"{SENDER_SECTOR_TABLE}: {sender_sector_count:,} distinct senders, "
      f"each mapping to exactly one sector (0 conflicts)")

# COMMAND ----------

# DBTITLE 1,Section 8: Data quality and reconciliation
# MAGIC %md
# MAGIC ## 8. Data quality and reconciliation
# MAGIC
# MAGIC Row counts, financial totals, cast-failure counts, postcode and date quality, duplicate detection (source ids and business keys), amount-band and sector distributions, and reference-dataset integrity — computed with single-pass aggregations over the persisted Bronze/Silver projections (aggregate output only; no individual owner names are displayed). The section closes with an idempotency test (re-running the snapshot-scoped writes must not change any counts) and a critical gate that fails the task if any critical check fails.

# COMMAND ----------

# DBTITLE 1,DQ metrics: casts, postcodes, duplicates
blank_col = lambda c: F.trim(F.col(c)).isNull() | (F.trim(F.col(c)) == "")

# --- single-pass metrics: bronze (raw strings) -----------------------------
bronze_metrics = bronze_partition_df.agg(
    F.count(F.lit(1)).alias("rows"),
    F.sum(F.when(blank_col("Amount"), 1).otherwise(0)).alias("blank_amount"),
    F.sum(F.when(blank_col("DateRec"), 1).otherwise(0)).alias("blank_daterec"),
    F.sum(F.when(blank_col("PCode"), 1).otherwise(0)).alias("blank_pcode"),
    F.sum(F.when(F.col("SenderName").isNull() | (F.trim(F.col("SenderName")) == ""), 1).otherwise(0)).alias("blank_sender"),
).collect()[0].asDict()

# --- single-pass metrics: silver (typed values) ----------------------------
silver_metrics = silver_sdf.agg(
    F.count(F.lit(1)).alias("rows"),
    F.sum(F.when(F.col("Amount").isNull(), 1).otherwise(0)).alias("null_amount"),
    F.sum(F.when(F.col("Amount") < 0, 1).otherwise(0)).alias("negative_amount"),
    F.sum(F.when(F.col("DateRec").isNull(), 1).otherwise(0)).alias("null_date"),
    F.sum(F.when(F.col("Postcode") == "Unknown", 1).otherwise(0)).alias("unknown_postcode"),
    F.max(F.abs(F.col("Amount"))).alias("max_abs_amount"),
).collect()[0].asDict()

# casting failures = non-blank bronze values that became null in silver
invalid_amount_cast = (bronze_metrics["rows"] - bronze_metrics["blank_amount"]) - (silver_metrics["rows"] - silver_metrics["null_amount"])
invalid_date_cast = (bronze_metrics["rows"] - bronze_metrics["blank_daterec"]) - (silver_metrics["rows"] - silver_metrics["null_date"])

# --- duplicate detection within the snapshot --------------------------------
dup_id_df = (
    bronze_partition_df.groupBy("_id").agg(F.count(F.lit(1)).alias("n"))
    .where(F.col("n") > 1)
)
dup_id_keys = dup_id_df.count()
dup_id_rows = dup_id_df.agg(F.sum("n").alias("s")).collect()[0]["s"] or 0

dup_biz_df = (
    silver_sdf.groupBy("ClientId_ActNo", "DateRec", "Amount", "SenderName")
    .agg(F.count(F.lit(1)).alias("n"))
    .where(F.col("n") > 1)
)
dup_biz_keys = dup_biz_df.count()
dup_biz_rows = dup_biz_df.agg(F.sum("n").alias("s")).collect()[0]["s"] or 0

print(f"Bronze rows: {bronze_metrics['rows']:,} | blank Amount: {bronze_metrics['blank_amount']:,} | blank DateRec: {bronze_metrics['blank_daterec']:,} | blank PCode: {bronze_metrics['blank_pcode']:,} | blank SenderName: {bronze_metrics['blank_sender']:,}")
print(f"Silver rows: {silver_metrics['rows']:,} | null/invalid Amount: {silver_metrics['null_amount']:,} (cast failures: {invalid_amount_cast:,}) | negative Amount: {silver_metrics['negative_amount']:,} | null/invalid DateRec: {silver_metrics['null_date']:,} (cast failures: {invalid_date_cast:,}) | Unknown postcode: {silver_metrics['unknown_postcode']:,} | max |Amount|: {silver_metrics['max_abs_amount']:,}")
print(f"Duplicate source _id keys: {dup_id_keys:,} (extra rows: {dup_id_rows:,}) | potential duplicate business records (keys): {dup_biz_keys:,} (extra rows: {dup_biz_rows:,})")

# COMMAND ----------

# DBTITLE 1,Financial reconciliation and distributions
# --- financial reconciliation: bronze raw total vs silver typed total ---------
bronze_amount_total = (
    bronze_partition_df
    .select(F.expr("try_cast(trim(Amount) AS DECIMAL(28,2))").alias("a"))
    .agg(F.sum("a").alias("total"))
    .collect()[0]["total"]
)
silver_amount_total = silver_sdf.agg(F.sum("Amount").alias("total")).collect()[0]["total"]

if bronze_amount_total != silver_amount_total:
    raise ValueError(
        f"Financial reconciliation failed: bronze total {bronze_amount_total} != silver total {silver_amount_total}"
    )
print(f"Financial reconciliation OK: bronze total = silver total = {silver_amount_total:,.2f}")

# --- amount interval distribution (ordered as in the original report) -------
interval_distribution = (
    silver_sdf.groupBy("Interval_Index", "Amount_Interval")
    .agg(F.count(F.lit(1)).alias("records"), F.sum("Amount").alias("amount_sum"))
    .orderBy("Interval_Index")
)
display(interval_distribution)

# --- sector distribution ------------------------------------------------------
sector_distribution = (
    silver_sdf.groupBy("Sector")
    .agg(F.count(F.lit(1)).alias("records"), F.countDistinct("SenderName").alias("distinct_senders"))
    .orderBy(F.desc("records"))
)
display(sector_distribution)

# COMMAND ----------

# DBTITLE 1,Reference DQ checks and code compatibility
ref_checks = {}

def check(name, value, detail=""):
    ref_checks[name] = {"value": int(value) if value is not None else None, "detail": detail}
    print(f"{name}: {value}{' - ' + detail if detail else ''}")

# --- reference mapping uniqueness --------------------------------------------
lga_map = spark.table(f"{CATALOG}.silver.postcode_to_lga")
sa2_map = spark.table(f"{CATALOG}.silver.postcode_to_sa2")
doc_map = spark.table(f"{CATALOG}.silver.doc_mapping")

check("postcode_to_lga_rows", lga_map.count())
check("postcode_to_lga_duplicate_postcodes",
      lga_map.count() - lga_map.select("postcode").distinct().count(),
      "each postcode maps to exactly one LGA in the recovered export")
check("postcode_to_sa2_rows", sa2_map.count())
check("postcode_to_sa2_duplicate_postcodes",
      sa2_map.count() - sa2_map.select("postcode").distinct().count())
check("doc_mapping_duplicate_keys",
      doc_map.count() - doc_map.select("doc_id", "postcode").distinct().count())
check("doc_mapping_ratio_le_50_excluded", doc_ratio_le_50, "original Power Query filter already applied upstream")
check("doc_mapping_invalid_postcodes_excluded", doc_invalid_pc)
check("lga_population_rows_without_code_excluded", lga_excluded_rows)
check("sa2_population_rows_without_code_excluded", sa2_excluded_rows)

# --- 2011 ASGS mapping codes vs 2022-23 population reference (compatibility) --
lga_pop = spark.table(f"{CATALOG}.silver.lga_population")
sa2_pop = spark.table(f"{CATALOG}.silver.sa2_population")

lga_codes_total = lga_map.select("lga_code_2011").distinct().count()
lga_codes_matched = (
    lga_map.select(F.col("lga_code_2011").alias("code"))
    .join(lga_pop.select(F.col("lga_code").alias("code")), "code", "left_semi")
    .select("code").distinct().count()
)
check("lga_mapping_distinct_codes", lga_codes_total)
check("lga_codes_matched_to_2022_23_population", lga_codes_matched,
      f"{lga_codes_matched}/{lga_codes_total} - mapping is 2011 ASGS including interstate LGAs; population table is QLD 2022-23, so unmatched codes are expected (2011 vs 2021+ geography and interstate rows)")

sa2_codes_total = sa2_map.select("sa2_maincode_2011").distinct().count()
sa2_codes_matched = (
    sa2_map.select(F.col("sa2_maincode_2011").alias("code"))
    .join(sa2_pop.select(F.col("sa2_code").alias("code")), "code", "left_semi")
    .select("code").distinct().count()
)
check("sa2_mapping_distinct_codes", sa2_codes_total)
check("sa2_codes_matched_to_2022_23_population", sa2_codes_matched,
      f"{sa2_codes_matched}/{sa2_codes_total} - 2011 SA2 boundaries differ substantially from the 2021-based population table; reported, not corrected")

# --- postcode coverage of the main silver dataset ----------------------------
main_postcodes = silver_sdf.where(F.col("Postcode") != "Unknown").select("Postcode").distinct()
main_pc_total = main_postcodes.count()
main_pc_covered = (
    main_postcodes.select(F.col("Postcode").alias("pc"))
    .join(lga_map.select(F.col("postcode").alias("pc")), "pc", "left_semi")
    .count()
)
check("distinct_postcodes_in_snapshot", main_pc_total)
check("postcodes_covered_by_lga_mapping", main_pc_covered,
      f"{main_pc_covered}/{main_pc_total} - unmatched postcodes are kept and reported, never discarded")

# --- years / financial years sanity -------------------------------------------
yr = spark.table(f"{CATALOG}.silver.years")
fy = spark.table(f"{CATALOG}.silver.financial_years")
check("years_rows", yr.count(), f"range {yr.agg(F.min('year')).collect()[0][0]}-{yr.agg(F.max('year')).collect()[0][0]}, no duplicates")
check("financial_years_rows", fy.count(), f"range {fy.agg(F.min('value')).collect()[0][0]}-{fy.agg(F.max('value')).collect()[0][0]}")
check("reference_files_ingested_or_skipped", len(reference_results),
      "checksum-stable reference versioning; unchanged files skipped on rerun")

# COMMAND ----------

# DBTITLE 1,Idempotency test
# --- idempotency test: re-run both snapshot-scoped writes and verify counts --
before_bronze = (
    spark.table(BRONZE_SNAPSHOT_TABLE).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).count()
)
before_silver = (
    spark.table(SILVER_MAIN_TABLE).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).count()
)

_, rerun_bronze_count = ingest_snapshot_to_bronze(manifest, csv_path)   # 2nd write, same date
write_silver_snapshot(build_silver_snapshot(bronze_partition_df))       # 2nd write, same date

after_bronze = (
    spark.table(BRONZE_SNAPSHOT_TABLE).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).count()
)
after_silver = (
    spark.table(SILVER_MAIN_TABLE).where(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE_OBJ)).count()
)

idempotent = (before_bronze == after_bronze == source_record_count) and (before_silver == after_silver == silver_record_count)
if not idempotent:
    raise ValueError(
        f"Idempotency test failed: bronze {before_bronze}->{after_bronze}, silver {before_silver}->{after_silver}"
    )
print(f"Idempotency verified: bronze {before_bronze:,} -> {after_bronze:,}, "
      f"silver {before_silver:,} -> {after_silver:,} (replaceWhere snapshot-scoped atomic replace, zero duplicates)")

# COMMAND ----------

# DBTITLE 1,DQ summary and critical gate
dq_summary = {
    "manifest_status": manifest["status"],
    "snapshot_file_exists": True,
    "snapshot_checksum_verified": True,
    "required_csv_columns_present": not MISSING_CSV_COLUMNS,
    "source_record_count": source_record_count,
    "bronze_record_count": bronze_record_count,
    "silver_record_count": silver_record_count,
    "bronze_amount_total": str(bronze_amount_total),
    "silver_amount_total": str(silver_amount_total),
    "invalid_or_null_amount": silver_metrics["null_amount"],
    "amount_cast_failures": invalid_amount_cast,
    "negative_amount": silver_metrics["negative_amount"],
    "invalid_or_null_date": silver_metrics["null_date"],
    "date_cast_failures": invalid_date_cast,
    "unknown_postcode": silver_metrics["unknown_postcode"],
    "duplicate_source_id_keys": dup_id_keys,
    "duplicate_business_record_keys": dup_biz_keys,
    "max_abs_amount": str(silver_metrics["max_abs_amount"]),
    "sender_sector_conflicts": multi_sector_senders,
    "idempotency_verified": idempotent,
    "reference_checks": ref_checks,
}

# --- critical gate: fail the task on any critical check failure ----------------
critical_failures = []
if not (source_record_count == bronze_record_count == silver_record_count):
    critical_failures.append("row counts do not reconcile")
if bronze_amount_total != silver_amount_total:
    critical_failures.append("financial totals do not reconcile")
if silver_metrics["max_abs_amount"] is not None and silver_metrics["max_abs_amount"] >= 10**12:
    critical_failures.append("amount exceeds DECIMAL(14,2) safe range")
if MISSING_CSV_COLUMNS:
    critical_failures.append(f"missing CSV columns: {MISSING_CSV_COLUMNS}")
if not idempotent:
    critical_failures.append("idempotency test failed")
if multi_sector_senders > 0:
    critical_failures.append("senders map to multiple sectors")

if critical_failures:
    raise ValueError(f"CRITICAL DQ failures - task failed: {critical_failures}")

DQ_RESULTS_JSON = json.dumps(dq_summary, default=str)
REFERENCE_VERSIONS_JSON = json.dumps(reference_results, default=str)

display(pd.DataFrame(
    [(k, v) for k, v in dq_summary.items() if k != "reference_checks"],
    columns=["metric", "value"],
))
print("All critical validation checks passed. Non-critical observations (invalid casts, unknown postcodes, potential duplicate business records) are reported above and stored in audit.pipeline_runs.")

# COMMAND ----------

# DBTITLE 1,Section 9: Audit logging and task values
# MAGIC %md
# MAGIC ## 9. Audit logging and downstream task values
# MAGIC
# MAGIC Run-level lineage and reconciliation evidence is appended to `audit.pipeline_runs`; reference dataset versions (checksums, column mappings, statuses) to `audit.reference_versions`. Downstream tasks receive the processed snapshot date, table names, record count and processing status as task values. A successful processing status is only ever published after every critical validation check in section 8 has passed.

# COMMAND ----------

# DBTITLE 1,Write audit tables
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_RUNS_TABLE} (
  run_id STRING,
  notebook STRING,
  snapshot_date DATE,
  source_file STRING,
  source_record_count BIGINT,
  bronze_record_count BIGINT,
  silver_record_count BIGINT,
  bronze_amount_total DECIMAL(38,2),
  silver_amount_total DECIMAL(38,2),
  invalid_amount_count BIGINT,
  negative_amount_count BIGINT,
  invalid_date_count BIGINT,
  missing_postcode_count BIGINT,
  duplicate_source_id_keys BIGINT,
  duplicate_business_keys BIGINT,
  dq_results STRING,
  reference_versions STRING,
  started_at TIMESTAMP,
  finished_at TIMESTAMP,
  processing_status STRING,
  failure_details STRING
)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_REF_TABLE} (
  run_id STRING,
  source_file STRING,
  source_sheet STRING,
  source_checksum STRING,
  record_count BIGINT,
  column_mapping STRING,
  dropped_empty_columns STRING,
  status STRING,
  ingested_at TIMESTAMP
)
""")

RUN_FINISHED_AT = datetime.now(timezone.utc).replace(tzinfo=None)

# pipeline run row (column order matches the table definition)
run_values = (
    RUN_ID,
    "03_bronze_to_silver",
    SNAPSHOT_DATE_OBJ,
    manifest["file_name"],
    source_record_count,
    bronze_record_count,
    silver_record_count,
    bronze_amount_total,
    silver_amount_total,
    silver_metrics["null_amount"],
    silver_metrics["negative_amount"],
    silver_metrics["null_date"],
    silver_metrics["unknown_postcode"],
    dup_id_keys,
    dup_biz_keys,
    DQ_RESULTS_JSON,
    REFERENCE_VERSIONS_JSON,
    RUN_STARTED_AT,
    RUN_FINISHED_AT,
    "SUCCESS",
    None,
    # gold layer columns (populated later by 04_silver_to_gold via MERGE on run_id)
    None,
    None,
    None,
)
run_df = spark.createDataFrame([run_values], schema=spark.table(AUDIT_RUNS_TABLE).schema)
run_df.write.format("delta").mode("append").saveAsTable(AUDIT_RUNS_TABLE)

# reference version rows (column order matches the table definition)
ref_rows = [
    (
        RUN_ID,
        r["file"],
        r["sheet"] or "Sheet1",
        r["checksum"],
        r["rows"],
        json.dumps(r["mapping"] or {}),
        json.dumps(r["empty_cols"] or []),
        r["status"],
        RUN_FINISHED_AT,
    )
    for r in reference_results.values()
]
ref_df = spark.createDataFrame(ref_rows, schema=spark.table(AUDIT_REF_TABLE).schema)
ref_df.write.format("delta").mode("append").saveAsTable(AUDIT_REF_TABLE)

print(f"Audit written: 1 row to {AUDIT_RUNS_TABLE}, {len(ref_rows)} rows to {AUDIT_REF_TABLE} (run_id={RUN_ID})")

# COMMAND ----------

# DBTITLE 1,Set task values and print final summary
# --- downstream task values (only published after all critical checks passed) ---
# dbutils.jobs.taskValues.set() is the supported API; it is a no-op when the
# notebook runs outside a job (standalone manual run), never an error
dbutils.jobs.taskValues.set(key="snapshot_date", value=SNAPSHOT_DATE)
dbutils.jobs.taskValues.set(key="snapshot_file", value=manifest["file_name"])
dbutils.jobs.taskValues.set(key="manifest_path", value=os.path.join(LOG_PATH, manifest["_manifest_file"]))
dbutils.jobs.taskValues.set(key="bronze_table", value=BRONZE_SNAPSHOT_TABLE)
dbutils.jobs.taskValues.set(key="silver_table", value=SILVER_MAIN_TABLE)
dbutils.jobs.taskValues.set(key="processed_record_count", value=int(silver_record_count))
dbutils.jobs.taskValues.set(key="processing_status", value="SUCCESS")

# release persisted intermediate data
silver_sdf.unpersist()
bronze_partition_df.unpersist()

print("=" * 78)
print(f"RUN {RUN_ID} - SUCCESS")
print(f"Snapshot            : {SNAPSHOT_DATE} ({manifest['file_name']}, sha256 {manifest['sha256'][:16]}...)")
print(f"Records             : source {source_record_count:,} -> bronze {bronze_record_count:,} -> silver {silver_record_count:,}")
print(f"Financial total     : {silver_amount_total:,.2f} (bronze == silver, reconciled)")
print(f"Data quality        : {silver_metrics['null_amount']:,} invalid/null amounts, "
      f"{invalid_date_cast:,} date cast failures, {silver_metrics['unknown_postcode']:,} unknown postcodes (all reported, none discarded)")
print(f"Reference datasets  : {len(reference_results)} ingested/versioned, checksum-stable")
print(f"Audit               : {AUDIT_RUNS_TABLE} + {AUDIT_REF_TABLE}")
print(f"Downstream values   : snapshot_date, snapshot_file, manifest_path, bronze_table, silver_table, processed_record_count, processing_status")

# COMMAND ----------

