# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Explore JSearch RapidAPI
# MAGIC %md
# MAGIC # Explore JSearch RapidAPI
# MAGIC
# MAGIC This notebook demonstrates how to:
# MAGIC 1. Load configuration from config.yaml
# MAGIC 2. Retrieve API keys from Databricks Secrets
# MAGIC 3. Call the JSearch RapidAPI endpoint
# MAGIC 4. Parse and inspect the response
# MAGIC
# MAGIC **JSearch API**: Search for jobs across multiple job boards (Indeed, LinkedIn, Glassdoor, etc.)

# COMMAND ----------

# DBTITLE 1,Load Configuration
import yaml
import os

# Load config.yaml
config_path = "/Workspace/Users/chrisryan2210@gmail.com/job_search_pipeline/config/config.yaml"

with open(config_path, 'r') as f:
    config = yaml.safe_load(f)

print("Configuration loaded:")
print(f"  Environment: {config['environment']}")
print(f"  Workspace path: {config['storage']['workspace_path']}")
print(f"  Keywords: {', '.join(config['filters']['keywords'])}")
print(f"  Locations: {', '.join(config['filters']['locations'])}")

# COMMAND ----------

# DBTITLE 1,Get API Key from Secrets
# Retrieve API key from Databricks Secrets
api_config = config['data_source']['rapid_api']
scope = api_config['api_key_secret_scope']
key = api_config['api_key_secret_key']

api_key = dbutils.secrets.get(scope=scope, key=key)

print("✓ API key retrieved from secrets")
print(f"  Scope: {scope}")
print(f"  Key name: {key}")
print(f"  API key: {'*' * 20} (hidden)")

# COMMAND ----------

# DBTITLE 1,Make API Call - Search Jobs
import requests
import json

# JSearch API endpoint
url = "https://jsearch.p.rapidapi.com/search"

# Search parameters
querystring = {
    "query": "data engineer in Dublin",  # Job title + location
    "page": "1",
    "num_pages": "1",
    "date_posted": "week"  # Options: all, today, 3days, week, month
}

# Headers with your RapidAPI key
headers = {
    "X-RapidAPI-Key": api_key,
    "X-RapidAPI-Host": "jsearch.p.rapidapi.com"
}

print("Calling JSearch API...")
print(f"  Query: {querystring['query']}")
print(f"  Date posted: {querystring['date_posted']}\n")

try:
    response = requests.get(url, headers=headers, params=querystring)
    response.raise_for_status()  # Raise error for bad status codes
    
    data = response.json()
    
    print(f"✓ API call successful!")
    print(f"  Status code: {response.status_code}")
    print(f"  Total results: {data.get('data', []) and len(data['data'])} jobs found")
    
except requests.exceptions.RequestException as e:
    print(f"✗ API call failed: {e}")
    data = None

# COMMAND ----------

# DBTITLE 1,Inspect Response Structure
if data:
    print("Response structure:")
    print(json.dumps(data, indent=2)[:2000])  # First 2000 chars
    
    print("\n" + "="*50)
    print("Available fields in response:")
    print("="*50)
    for key in data.keys():
        print(f"  - {key}: {type(data[key]).__name__}")

# COMMAND ----------

# DBTITLE 1,Parse and Display Job Results
if data and 'data' in data:
    jobs = data['data']
    
    print(f"Found {len(jobs)} jobs:\n")
    print("="*80)
    
    for i, job in enumerate(jobs[:5], 1):  # Show first 5 jobs
        print(f"\n{i}. {job.get('job_title', 'N/A')}")
        print(f"   Company: {job.get('employer_name', 'N/A')}")
        print(f"   Location: {job.get('job_city', 'N/A')}, {job.get('job_country', 'N/A')}")
        print(f"   Posted: {job.get('job_posted_at_datetime_utc', 'N/A')}")
        print(f"   Employment Type: {job.get('job_employment_type', 'N/A')}")
        print(f"   Link: {job.get('job_apply_link', 'N/A')[:60]}...")
        print(f"   Salary: {job.get('job_salary', 'N/A')}")
    
    print("\n" + "="*80)
    print(f"\nShowing 5 of {len(jobs)} total results")
else:
    print("No job data available")

# COMMAND ----------

# DBTITLE 1,Convert to DataFrame
import pandas as pd
from pyspark.sql import SparkSession

if data and 'data' in data:
    # Convert to pandas DataFrame first
    df_pandas = pd.DataFrame(data['data'])
    
    print(f"Pandas DataFrame shape: {df_pandas.shape}")
    print(f"\nColumns ({len(df_pandas.columns)}):")
    print(df_pandas.columns.tolist())
    
    # Convert to Spark DataFrame
    spark = SparkSession.builder.getOrCreate()
    df_spark = spark.createDataFrame(df_pandas)
    
    print(f"\nSpark DataFrame schema:")
    df_spark.printSchema()
    
    # Display a few rows
    print("\nSample data:")
    display(df_spark.select(
        "job_title", 
        "employer_name", 
        "job_city", 
        "job_posted_at_datetime_utc",
        "job_employment_type"
    ).limit(10))
else:
    print("No data to convert")

# COMMAND ----------

