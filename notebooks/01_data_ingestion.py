# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Test Configuration Loading
# MAGIC %md
# MAGIC # Test Configuration Loading
# MAGIC
# MAGIC This notebook tests loading the config.yaml file and verifying the settings.

# COMMAND ----------

# DBTITLE 1,Import Libraries
import os 
import yaml

# COMMAND ----------

# MAGIC %md
# MAGIC ### 01: Importing & Testing the config yaml file

# COMMAND ----------

# DBTITLE 1,Load and Parse Config
# Config Path
config_path = "/Workspace/Users/chrisryan2210@gmail.com/job_search_pipeline/config/config.yaml"

# Opening the config.yaml file and printing contents
with open(config_path, 'r') as file:
    config = yaml.safe_load(file)

print("Configuration loaded:")
print(f"  Environment: {config['environment']}")
print(f"  Workspace path: {config['storage']['workspace_path']}")
print(f"  Keywords: {', '.join(config['filters']['keywords'])}")
print(f"  Locations: {', '.join(config['filters']['locations'])}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 02: Retrieve API keys from Databricks Secrets

# COMMAND ----------

# They are accesses similar to an array
api_config = config['data_source']['rapid_api']
scope = api_config['api_key_secret_scope']
key = api_config['api_key_secret_key']

# Pass the secrets above to this function to retrieve api key
api_key = dbutils.secrets.get(scope= scope, key= key)

# Check if key exists
if api_key:
    print('Key retrieved successfuly')
else:
    print('Key not found')

# COMMAND ----------

# MAGIC %md
# MAGIC ### 03: Test API Call

# COMMAND ----------

import requests
import json

url = api_config['base_url']
location = config['filters']['locations'][0]
job_type = config['filters']['keywords'][0]

querystring = {
    "time_frame":"7d",
    "limit":"10",
    "offset":"0",
    "description_format":"text",
    "title":job_type,
    "location":location,
    "ai_employment_type": ["FULL_TIME"]
}

headers = {
	"x-rapidapi-key": api_key,
	"x-rapidapi-host": "linkedin-job-search-api.p.rapidapi.com",
	"Content-Type": "application/json"
}

print("Calling JSearch API...")
# print(f"  Query: {querystring['query']}")
# print(f"  Date posted: {querystring['date_posted']}\n")

try: 
    response = requests.get(url, headers= headers, params= querystring)
      
    response.raise_for_status() # Raise error for bad status code
    
    data = response.json()

    print("API call successful!")
    print(f"Status Code: {response.status_code}")
    # print(f"  Total results: {data.get('data', []) and len(data['data'])} jobs found")
    
except requests.exceptions.RequestException as e:
    print(f"API call failed: {e}")
    data = None



# COMMAND ----------

# MAGIC %md
# MAGIC ### 04: Testing the data

# COMMAND ----------

from pyspark.sql import SparkSession
import pandas as pd
from datetime import datetime, timezone

# Put into Pandas df first
pandas_df = pd.DataFrame(data)
pandas_df['ingestion_timestamp'] = datetime.now(timezone.utc)
# print(pandas_df.columns.tolist())

# Convert to spark DF
spark = SparkSession.builder.getOrCreate()
spark_df = spark.createDataFrame(pandas_df)
# display(spark_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 05: Initial Creation of Delta Table

# COMMAND ----------

# DBTITLE 1,Write to Delta Lake
# from pyspark.sql.functions import current_timestamp, lit, to_json, from_json, col
# from pyspark.sql.types import StringType

# # Clean schema by converting complex types to JSON strings and back
# # This removes VOID types that Delta doesn't support
# jobs_clean = spark_df

# # Convert problematic nested columns to JSON strings
# for column in ['locations', 'location_requirements', 'salary']:
#     if column in jobs_clean.columns:
#         jobs_clean = jobs_clean.withColumn(column, to_json(col(column)))

# # Add metadata columns
# jobs_with_metadata = jobs_clean \
#     .withColumn("ingestion_timestamp", current_timestamp()) \
#     .withColumn("search_keyword", lit(job_type)) \
#     .withColumn("search_location", lit(location))

# # Define table location
# table_name = "job_search_pipeline.bronze_layer.raw_linkedin_jobs"

# print(f"Writing {jobs_with_metadata.count()} jobs to {table_name}...")

# # Write to Delta Lake
# jobs_with_metadata.write \
#     .format("delta") \
#     .mode("append") \
#     .option("mergeSchema", "true") \
#     .saveAsTable(table_name)

# print(f"✓ Successfully wrote data to {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 06: Staging Table Creation

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, to_json, from_json, col
from pyspark.sql.types import StringType

# Delta tables dont support VOID type so we need to do some cleaning on the nested JSON columns first
jobs_clean = spark_df
for column in ['locations', 'location_requirements', 'salary']:
    if col in jobs_clean.columns:
        jobs_clean = jobs_clean.withColumn(column, to_json(col(column)))

# Adding meta_data columns
jobs_with_meta_data = jobs_clean \
    .withColumn("ingestion_time_stamp", current_timestamp()) \
    .withColumn("search_keyword", lit(job_type)) \
    .withColumn("search_location", lit(location))

# Defining stg table location
stg_table = "job_search_pipeline.bronze_layer.stg_linkedin_jobs"

# Insert to stg table
print(f"Inserting {jobs_with_meta_data.count()} rows into the staging table...")

jobs_with_metadata.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(stg_table)

print("Successfully loaded data to staging table")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 07: Merge data from stg -> raw

# COMMAND ----------

from delta.tables import DeltaTable

bronze_table = DeltaTable.forName(spark, "job_search_pipeline.bronze_layer.raw_linkedin_jobs")

stg_table = DeltaTable.forName(spark, "job_search_pipeline.bronze_layer.stg_linkedin_jobs")
stg_df = stg_table.toDF()

# Merging using the job_id
bronze_table.alias("bronze") \
    .merge(
        stg_df.alias("staging"), 
        "bronze.id = staging.id"
    ) \
    .whenMatchedUpdateAll() \
    .whenNotMatchedInsertAll() \
    .execute()

# COMMAND ----------

# Print history of table to see what changed
merge_history = bronze_table.history(1)
display(merge_history.select(
    "version",
    "timestamp",
    "operationMetrics.numTargetRowsInserted",
    "operationMetrics.numTargetRowsUpdated"
))