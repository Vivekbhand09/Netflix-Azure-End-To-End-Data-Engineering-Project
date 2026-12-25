# Databricks notebook source
from pyspark.sql.functions import * 
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver Netflix Countries Data Transformation

# COMMAND ----------

df = spark.read.format("csv")\
        .option("header",True)\
        .option("inferSchema",True)\
        .load("abfss://bronze@vivstandardisedzone.dfs.core.windows.net/netflix_countries")

# COMMAND ----------

df = df.dropna(subset=["show_id", "country"])

# COMMAND ----------

df.count()

# COMMAND ----------

df.write.format("delta")\
        .mode("overwrite")\
        .option("path","abfss://silver@vivstandardisedzone.dfs.core.windows.net/netflix_countries")\
        .save()