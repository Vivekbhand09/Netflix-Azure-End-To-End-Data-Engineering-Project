# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental Data Loading using AutoLoader

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS netflix_catalog.net_schema;

# COMMAND ----------

checkpoint_location = "abfss://silver@vivstandardisedzone.dfs.core.windows.net/checkpoint"

# COMMAND ----------

df = spark.readStream\
      .format("cloudFiles")\
      .option("cloudFiles.format", "csv")\
      .option("cloudFiles.schemaLocation", checkpoint_location)\
      .load("abfss://raw@vivstandardisedzone.dfs.core.windows.net")

# COMMAND ----------

df.writeStream\
  .option("checkpointLocation", checkpoint_location)\
  .trigger(availableNow=True)\
  .start("abfss://bronze@vivstandardisedzone.dfs.core.windows.net/netflix_titles")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from delta.`abfss://bronze@vivstandardisedzone.dfs.core.windows.net/netflix_titles`