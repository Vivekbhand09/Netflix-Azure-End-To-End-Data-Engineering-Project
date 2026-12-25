# Databricks notebook source
var = dbutils.jobs.taskValues.get(taskKey="Weekday_Lookup",key="weekoutput")

# COMMAND ----------

import calendar

today = calendar.day_name[var - 1]

if var != 7:
    print(f"Today is not Sunday, Today is {today}")
else:
    print("Today is Sunday")