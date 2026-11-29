# Databricks notebook source
display(spark.sql("SHOW CATALOGS"))

# COMMAND ----------

spark.sql("""
    CREATE CATALOG IF NOT EXISTS qld_unclaimed_money
""")

# COMMAND ----------

CATALOG = "qld_unclaimed_money"

schemas = [
    "raw",
    "bronze",
    "silver",
    "gold",
    "audit"
]

for schema in schemas:
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}
    """)

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    qld_unclaimed_money.raw.source_files
""")

# COMMAND ----------

BASE_PATH = "/Volumes/qld_unclaimed_money/raw/source_files"

folders = [
    "unclaimed_money",
    "reference",
    "api_test",
    "logs"
]

for folder in folders:
    dbutils.fs.mkdirs(f"{BASE_PATH}/{folder}")

display(dbutils.fs.ls(BASE_PATH))