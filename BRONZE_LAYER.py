# Databricks notebook source
# MAGIC %md
# MAGIC ###READ CSV FILES USING SPARK TO UNDERSTANDING DATA

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Path Understanding 

# COMMAND ----------

dbutils.fs.ls("dbfs:/FileStore/raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Change file format csv to parquet and save this file into Bronze layer

# COMMAND ----------

# MAGIC %md
# MAGIC ####1. For Airline data Bronze data ingestion

# COMMAND ----------

airlines_data = spark.read.csv("dbfs:/FileStore/raw/airlines.csv", header=True)

airlines_data.write.mode("overwrite").format("delta").save("dbfs:/Flight-data/Bronze/airlines")



# COMMAND ----------

# MAGIC %md
# MAGIC ####2. For Airports data Bronze data ingestion

# COMMAND ----------

airports_data = spark.read.option("header","true").option("inferSchema",True).csv("dbfs:/FileStore/raw/airports.csv")

airports_data.write.mode("overwrite").format("delta").save("dbfs:/Flight-data/Bronze/airports")

airlines_data.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ####3. Flights (Historical) – Bronze Ingestion (Batch)

# COMMAND ----------

flights_hist_bronze_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("dbfs:/FileStore/raw/flights_sample.csv")
)

flights_hist_bronze_df.write \
    .mode("overwrite") \
    .parquet("dbfs:/Flight-data/Bronze/flights_historical")

# COMMAND ----------

# MAGIC %md
# MAGIC ####4. Flights (Latest) – Bronze Streaming Ingestion

# COMMAND ----------

dbutils.fs.ls("dbfs:/FileStore/raw/")

# COMMAND ----------

dbutils.fs.rm(
    "dbfs:/flight-data/bronze/_checkpoints/flights_stream",
    recurse=True
)

# COMMAND ----------

flight_schema = spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_historical"
).schema

# COMMAND ----------

# MAGIC %md
# MAGIC ###NOW STREAMING WILL WORK (THIS IS THE STREAM READ)

# COMMAND ----------

flights_stream_read_df = spark.readStream \
    .schema(flight_schema) \
    .option("header", True) \
    .csv("dbfs:/FileStore/raw/flights_latest/")

# COMMAND ----------

flights_stream_read_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option(
        "checkpointLocation",
        "dbfs:/flight-data/bronze/_checkpoints/flights_stream"
    ) \
    .start("dbfs:/flight-data/bronze/flights_stream")

# COMMAND ----------

spark.read.option("header", True) \
    .csv("dbfs:/flight-data/bronze/flights_stream") \
    .count()

# COMMAND ----------

# MAGIC %md
# MAGIC ###STEP 1: VERIFY INPUT COUNT (STATIC CHECK)

# COMMAND ----------

spark.read.option("header", True) \
    .csv("dbfs:/FileStore/raw/flights_latest/") \
    .count()

# COMMAND ----------

for q in spark.streams.active:
    q.stop()

# COMMAND ----------

dbutils.fs.rm(
    "dbfs:/flight-data/bronze/_checkpoints/flights_stream",
    recurse=True
)

# COMMAND ----------

flight_schema = spark.read.option("header", True) \
    .csv("dbfs:/FileStore/raw/flights_latest/") \
    .schema

# COMMAND ----------

flights_stream_df = spark.readStream \
    .schema(flight_schema) \
    .option("header", True) \
    .csv("dbfs:/FileStore/raw/flights_latest/")

# COMMAND ----------

query = flights_stream_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .trigger(once=True) \
    .option(
        "checkpointLocation",
        "dbfs:/flight-data/bronze/_checkpoints/flights_stream"
    ) \
    .start("dbfs:/flight-data/bronze/flights_stream")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Read Bronze data

# COMMAND ----------

spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_stream"
).count()

# COMMAND ----------

print("Bronze streaming started successfully")