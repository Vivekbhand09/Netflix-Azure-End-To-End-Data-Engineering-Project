# Databricks notebook source
from pyspark.sql.functions import * 
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver Netflix Category Data Transformation

# COMMAND ----------

df = spark.read.format("csv")\
        .option("header",True)\
        .option("inferSchema",True)\
        .load("abfss://bronze@vivstandardisedzone.dfs.core.windows.net/netflix_category")

# COMMAND ----------

df = df.dropna(subset=["show_id", "listed_in"])

# COMMAND ----------

df.count()

# COMMAND ----------

df.write.format("delta")\
        .mode("overwrite")\
        .option("path","abfss://silver@vivstandardisedzone.dfs.core.windows.net/netflix_category")\
        .save()