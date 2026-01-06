# Databricks notebook source
# MAGIC %md
# MAGIC ###1. GOLD: Monthly Airline Performance

# COMMAND ----------

dbutils.fs.ls("dbfs:/flight-data/silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ###STEP 1: READ SILVER TABLES

# COMMAND ----------

dim_airlines_df = spark.read.parquet(
    "dbfs:/flight-data/silver/dim_airlines"
)

# COMMAND ----------

gold_airlines_df = dim_airlines_df.select(
    "AIRLINE_CODE",
    "AIRLINE_NAME"
).dropDuplicates()

# COMMAND ----------

# MAGIC %md
# MAGIC ###write those airlines data into parquet

# COMMAND ----------

gold_airlines_df.write \
    .mode("overwrite") \
    .parquet("dbfs:/flight-data/gold/airline_master")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Read Silver data 

# COMMAND ----------

dim_airlines_df = spark.read.parquet(
    "dbfs:/flight-data/silver/dim_airlines"
)

dim_airports_df = spark.read.parquet(
    "dbfs:/flight-data/silver/dim_airports"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ###CONVERT TO PANDAS TO SUPPORT MATPLOTLIB

# COMMAND ----------

airlines_pd = dim_airlines_df.toPandas()
airports_pd = dim_airports_df.toPandas()

# COMMAND ----------

# MAGIC %md
# MAGIC ###DASHBOARD 1: AIRLINES DISTRIBUTION (VERY IMPORTANT)
# MAGIC What it shows
# MAGIC
# MAGIC
# MAGIC
# MAGIC Easy executive-level metric

# COMMAND ----------

import matplotlib.pyplot as plt

plt.figure(figsize=(8,5))
plt.bar(
    airlines_pd["AIRLINE_CODE"],
    range(len(airlines_pd)),
)
plt.title("Active Airlines Distribution", fontsize=14)
plt.xlabel("Airline Code")
plt.ylabel("Count Index")
plt.xticks(rotation=45)
plt.grid(axis="y", linestyle="--", alpha=0.7)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ###“This shows the airline coverage handled by the platform.”

# COMMAND ----------

# MAGIC %md
# MAGIC ###DASHBOARD : 2 AIRLINE STATUS

# COMMAND ----------

delta_df = spark.read.format("delta").load(
    "dbfs:/flight-data/silver/dim_airlines_delta"
).toPandas()

status_counts = delta_df["is_current"].value_counts()

plt.figure(figsize=(6,6))
plt.pie(
    status_counts,
    labels=['Active' if x else 'Historical' for x in status_counts.index],
    autopct="%1.1f%%",
    startangle=140
)
plt.title("Airline Record Status (SCD Type 2)", fontsize=14)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ###DATA QUALITY ANALYSIS

# COMMAND ----------

null_counts = airlines_pd.isnull().sum()

plt.figure(figsize=(10,5))
plt.bar(null_counts.index, null_counts.values)
plt.title("Data Quality - Null Value Distribution (Airlines)", fontsize=14)
plt.xticks(rotation=45)
plt.grid(axis="y", linestyle="--", alpha=0.7)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ###EXECUTIVE KPI TILE

# COMMAND ----------

plt.figure(figsize=(8,3))
plt.axis("off")

plt.text(0.1, 0.5, f"Total Airlines: {len(airlines_pd)}", fontsize=16)
plt.text(0.5, 0.5, f"Total Airports: {len(airports_pd)}", fontsize=16)

plt.title("Operational KPIs", fontsize=16)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ###PRESENTING TOP AIRPORTS (OPERATIONAL VIEW)

# COMMAND ----------

top_airports = airports_pd.head(15)

plt.figure(figsize=(10,5))
plt.bar(
    top_airports["AIRPORT_CODE"],
    range(len(top_airports)),
)
plt.title("Top Airports by Operational Presence", fontsize=14)
plt.xlabel("Airport Code")
plt.ylabel("Operational Rank")
plt.xticks(rotation=45)
plt.grid(axis="y", linestyle="--", alpha=0.7)
plt.show()

# COMMAND ----------

status_counts = delta_df['is_current'].value_counts()

plt.figure(figsize=(6,6))
plt.pie(
    status_counts,
    labels=status_counts.index,
    autopct="%1.1f%%",
    startangle=140,
    colors=["#FF9800", "#F44336"]
)
plt.title("Airline Master SCD Type-2 Status", fontsize=14, fontweight="bold")
plt.show()