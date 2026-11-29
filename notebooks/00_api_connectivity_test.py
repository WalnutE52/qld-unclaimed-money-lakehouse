# Databricks notebook source
import requests

API_URL = "https://www.data.qld.gov.au/api/action/datastore_search"

RESOURCE_ID = "872065ae-ddfd-4b5f-ad15-e1935dadd883"

params = {
    "resource_id": RESOURCE_ID,
    "limit": 5
}

response = requests.get(
    API_URL,
    params=params,
    timeout=30
)

print("Status Code:", response.status_code)

# COMMAND ----------

response.raise_for_status()

data = response.json()

print("Success:", data.get("success"))

if data.get("success"):
    result = data["result"]

    print("Total Records:", result.get("total"))
    print("Returned Records:", len(result["records"]))

    print("\nAvailable Fields:")

    for field in result["fields"]:
        print(field["id"], "-", field["type"])
else:
    print("API Error:", data.get("error"))

# COMMAND ----------

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    qld_unclaimed_money.raw.source_files
""")