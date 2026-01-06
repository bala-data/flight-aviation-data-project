# Databricks notebook source
# MAGIC %md
# MAGIC ###For Identify the Bronze Path Implement the Data Transformation

# COMMAND ----------

dbutils.fs.ls("dbfs:/Flight-data/Bronze/")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Read First Dataset Airlines

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

df_airlines = spark.read.format("delta").load("dbfs:/Flight-data/Bronze/airlines")
df_airlines.show()

# COMMAND ----------

df_airlines.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Make A Directory in Silver

# COMMAND ----------

dbutils.fs.mkdirs("dbfs:/flight-data/silver")

# COMMAND ----------

dbutils.fs.ls("dbfs:/flight-data/bronze/flights_stream")

# COMMAND ----------

from pyspark.sql.functions import col, when
flights_hist_bronze = spark.read.parquet(
    "dbfs:/Flight-data/Bronze/flights_historical"
)

flights_stream_bronze = spark.read.format('parquet').load(
    "dbfs:/flight-data/bronze/flights_stream"
)

# COMMAND ----------

flights_hist_bronze = spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_historical"
)

schema = flights_hist_bronze.schema


flights_stream_bronze = spark.read.schema(schema).parquet(
    "dbfs:/flight-data/bronze/flights_stream"
)

# COMMAND ----------

flights_union_df = flights_hist_bronze

# COMMAND ----------

dbutils.fs.cp(
    "dbfs:/FileStore/raw/flights_sample.csv",
    "dbfs:/FileStore/raw/flights_latest/flights_001.csv"
)

# COMMAND ----------

dbutils.fs.ls("dbfs:/flight-data/bronze/flights_stream")

# COMMAND ----------

# MAGIC %md
# MAGIC ###CHECK ALL SCHEMA IN BRONZE IN FLIGHT STREAM

# COMMAND ----------

flights_hist_bronze = spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_historical"
)

schema = flights_hist_bronze.schema

flights_stream_bronze = spark.read.schema(schema).parquet(
    "dbfs:/flight-data/bronze/flights_stream"
)

flights_union_df = flights_hist_bronze.unionByName(
    flights_stream_bronze, allowMissingColumns=True
)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Read Bronze Historical flights

# COMMAND ----------

flights_hist_bronze = spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_historical"
)

flights_hist_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ###1️ .  AIRLINES → Silver Dimension
# MAGIC Operations Applied
# MAGIC
# MAGIC ✔ Schema validation
# MAGIC ✔ Rename columns (standardization)
# MAGIC ✔ Remove duplicates
# MAGIC ✔ Null handling

# COMMAND ----------

from pyspark.sql.functions import col,trim
airlines_bronze = spark.read.format("delta").load(
    "dbfs:/Flight-data/Bronze/airlines"
)
airlines_bronze.show()

# COMMAND ----------

airlines_silver = airlines_bronze \
    .select(
        trim(col("IATA_CODE")).alias("AIRLINE_CODE"),
        trim(col("AIRLINE")).alias("AIRLINE_NAME")
    ) \
    .dropDuplicates(["AIRLINE_CODE"]) \
    .filter(col("AIRLINE_CODE").isNotNull())

airlines_silver.write \
    .mode("overwrite") \
    .parquet("dbfs:/flight-data/silver/dim_airlines")

# COMMAND ----------

# MAGIC %md
# MAGIC ###AIRPORTS → Silver Dimension
# MAGIC Operations Applied

# COMMAND ----------

airports_bronze = spark.read.format("delta").load(
    "dbfs:/Flight-data/Bronze/airports"
)
airports_bronze.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Casting Data Types and alias On Regular Columns

# COMMAND ----------

airports_silver = airports_bronze \
    .select(
        trim(col("IATA_CODE")).alias("AIRPORT_CODE"),
        trim(col("AIRPORT")).alias("AIRPORT_NAME"),
        trim(col("CITY")).alias("CITY"),
        trim(col("STATE")).alias("STATE"),
        col("LATITUDE").cast("double"),
        col("LONGITUDE").cast("double")
    ) \
    .dropDuplicates(["AIRPORT_CODE"]) \
    .filter(col("AIRPORT_CODE").isNotNull())

airports_silver.write \
    .mode("overwrite") \
    .parquet("dbfs:/flight-data/silver/dim_airports")

# COMMAND ----------

# MAGIC %md
# MAGIC ###FLIGHTS → Silver Fact Table

# COMMAND ----------

flights_hist_bronze = spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_historical"
)

schema = flights_hist_bronze.schema

flights_stream_bronze = spark.read \
    .schema(schema) \
    .parquet("dbfs:/flight-data/bronze/flights_stream")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Merge Batch + Streaming

# COMMAND ----------

flights_union = flights_hist_bronze.unionByName(
    flights_stream_bronze,
    allowMissingColumns=True
)
flights_union.display()

# COMMAND ----------

flights_clean = flights_union \
    .withColumn("DEPARTURE_DELAY", col("DEPARTURE_DELAY").cast("int")) \
    .withColumn("ARRIVAL_DELAY", col("ARRIVAL_DELAY").cast("int")) \
    .withColumn("CANCELLED", col("CANCELLED").cast("int")) \
    .withColumn("DIVERTED", col("DIVERTED").cast("int")) \
    .fillna({
        "DEPARTURE_DELAY": 0,
        "ARRIVAL_DELAY": 0,
        "CANCELLED": 0,
        "DIVERTED": 0
    })



# COMMAND ----------

# MAGIC %md
# MAGIC ###remove duplicates 

# COMMAND ----------

flights_dedup = flights_clean.dropDuplicates(
    ["FLIGHT_NUMBER", "YEAR", "MONTH", "DAY"]
)

# COMMAND ----------

flights_silver = flights_dedup \
    .withColumn(
        "IS_DELAYED",
        when(col("DEPARTURE_DELAY") > 15, 1).otherwise(0)
    ) \
    .withColumn(
        "IS_CANCELLED",
        when(col("CANCELLED") == 1, 1).otherwise(0)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Applying Partitions on top of Parquet for better Optimizing

# COMMAND ----------

flights_silver.write \
    .mode("overwrite") \
    .partitionBy("YEAR", "MONTH") \
    .parquet("dbfs:/flight-data/silver/fact_flights")

# COMMAND ----------

# MAGIC %md
# MAGIC ###To Understand path for silver

# COMMAND ----------

dbutils.fs.ls("dbfs:/flight-data/silver/")

# COMMAND ----------

spark.read.parquet(
    "dbfs:/flight-data/silver/dim_airlines"
).display()

spark.read.parquet(
    "dbfs:/flight-data/silver/dim_airports"
).display()




# COMMAND ----------

bronze_schema = spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_stream"
).schema

# COMMAND ----------

bronze_stream_df = spark.readStream \
    .schema(bronze_schema) \
    .parquet("dbfs:/flight-data/bronze/flights_stream")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Apply the SAME Silver transformations

# COMMAND ----------

from pyspark.sql.functions import col

silver_stream_df = bronze_stream_df \
    .withColumn("is_cancelled", col("CANCELLED") == 1) \
    .withColumn("is_diverted", col("DIVERTED") == 1) \
    .filter(col("YEAR") == 2015)

# COMMAND ----------

silver_stream_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .trigger(once=True)\
    .option(
        "checkpointLocation",
        "dbfs:/flight-data/silver/_checkpoints/fact_flights_stream"
    ) \
    .start("dbfs:/flight-data/silver/fact_flights")

# COMMAND ----------

# MAGIC %md
# MAGIC ###read flight_latest
# MAGIC

# COMMAND ----------

spark.read.option("header", True) \
    .csv("dbfs:/FileStore/raw/flights_latest/") \
    .count()

# COMMAND ----------

# MAGIC %md
# MAGIC ###CONVERT EXISTING SILVER DIM TO DELTA 

# COMMAND ----------

spark.read.parquet("dbfs:/flight-data/silver/dim_airlines")\
      .write.format("delta").mode("overwrite").save("dbfs:/flight-data/silver/dim_airlines_delta")

# COMMAND ----------

# MAGIC %md
# MAGIC ##To verify the Schema in delta table

# COMMAND ----------

spark.read.format("delta") \
    .load("dbfs:/flight-data/silver/dim_airlines_delta") \
    .printSchema()

# COMMAND ----------

dbutils.fs.ls("dbfs:/flight-data/silver/dim_airlines_delta")

# COMMAND ----------

# MAGIC %md
# MAGIC ###ADD SCD COLUMNS ONE TIME OPERATIONS

# COMMAND ----------

from pyspark.sql.functions import lit, current_date

dim_airline_df = spark.read.format("delta") \
    .load("dbfs:/flight-data/silver/dim_airlines_delta")

dim_airline_scd_df = dim_airline_df \
    .withColumn("effective_start_date", current_date()) \
    .withColumn("effective_end_date", lit("2030-12-01")) \
    .withColumn("is_current", lit(True))

# COMMAND ----------

dim_airline_scd_df.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true").save("dbfs:/flight-data/silver/dim_airlines_delta")

# COMMAND ----------

source_df = spark.read.option("header", True) \
    .csv("dbfs:/FileStore/raw/airlines.csv")

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import current_date, lit

# 1️⃣ Read Silver airlines (make sure this runs FIRST)
silver_airlines_df = spark.read.parquet(
    "dbfs:/flight-data/silver/dim_airlines"
)

# 2️⃣ Load Delta target
delta_airlines = DeltaTable.forPath(
    spark,
    "dbfs:/flight-data/silver/dim_airlines_delta"
)

# 3️⃣ SCD TYPE 2 MERGE
delta_airlines.alias("tgt") \
.merge(
    source=silver_airlines_df.alias("src"),
    condition="""
        tgt.AIRLINE_CODE = src.AIRLINE_CODE
        AND tgt.is_current = true
    """
) \
.whenMatchedUpdate(
    condition="tgt.AIRLINE_NAME <> src.AIRLINE_NAME",
    set={
        "effective_end_date": current_date(),
        "is_current": lit(False)
    }
) \
.whenNotMatchedInsert(
    values={
        "AIRLINE_CODE": "src.AIRLINE_CODE",
        "AIRLINE_NAME": "src.AIRLINE_NAME",
        "effective_start_date": current_date(),
        "effective_end_date": lit("2030-12-31"),
        "is_current": lit(True)
    }
) \
.execute()

# COMMAND ----------

spark.read.format("delta") \
    .load("dbfs:/flight-data/silver/dim_airlines_delta") \
    .orderBy("AIRLINE_CODE", "effective_start_date") \
    .show(truncate=False)

# COMMAND ----------

spark.read.format("delta") \
.load("dbfs:/flight-data/silver/dim_airlines_delta") \
.cache()

# COMMAND ----------

airlines_silver.printSchema()
airports_silver.printSchema()
flights_silver.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ###FILE FORMAT OPTIMIZATION ON FLIGHT FACT TABLE CREATION

# COMMAND ----------

# MAGIC %md
# MAGIC ##SILVER FACT TABLE

# COMMAND ----------

bronze_flights_df = spark.read.parquet(
    "dbfs:/flight-data/bronze/flights_stream"
)

# COMMAND ----------

silver_fact_flights_df = bronze_flights_df

bronze_flights_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###clean + prepare Fact coloumn 

# COMMAND ----------

from pyspark.sql.functions import col, concat_ws, to_date, lpad

fact_df_step1 = silver_fact_flights_df.withColumn(
    "FLIGHT_DATE",
    to_date(
        concat_ws(
            "-",
            col("YEAR"),
            lpad(col("MONTH"), 2, "0"),
            lpad(col("DAY"), 2, "0")
        ),
        "yyyy-MM-dd"
    )
)

# COMMAND ----------

silver_fact_flights_df = silver_fact_flights_df.filter(
    col("DAY").isNotNull()
)

# COMMAND ----------

silver_fact_flights_df.printSchema()
silver_fact_flights_df.display(5, False)

# COMMAND ----------

# MAGIC %md
# MAGIC ###write silver fact table 

# COMMAND ----------

silver_fact_flights_df.write \
    .mode("overwrite") \
    .parquet("dbfs:/flight-data/silver/fact_flights")

# COMMAND ----------

dbutils.fs.ls("dbfs:/flight-data/silver/fact_flights/YEAR=2015")

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DateType
)

# COMMAND ----------

fact_schema = StructType([
    StructField("FLIGHT_DATE", DateType(), True),
    StructField("AIRLINE_CODE", StringType(), True),
    StructField("FLIGHT_NUMBER", StringType(), True),
    StructField("ORIGIN_AIRPORT", StringType(), True),
    StructField("DESTINATION_AIRPORT", StringType(), True),
    StructField("DEPARTURE_DELAY", IntegerType(), True),
    StructField("ARRIVAL_DELAY", IntegerType(), True),
    StructField("CANCELLED", IntegerType(), True),
    StructField("DIVERTED", IntegerType(), True),
    StructField("DISTANCE", IntegerType(), True),
    StructField("AIR_TIME", IntegerType(), True),
    StructField("YEAR", IntegerType(), True),
    StructField("MONTH", IntegerType(), True)
])

# COMMAND ----------

fact_df = spark.read \
    .schema(fact_schema) \
    .parquet("dbfs:/flight-data/silver/fact_flights")

# COMMAND ----------


fact_df.count()


# COMMAND ----------

bronze_flights_df = spark.read.option("header", True).csv(
    "dbfs:/FileStore/raw/flights_latest/flights_latest.csv"  # Verify the file exists at this path or update the path accordingly
)

# COMMAND ----------

silver_fact_flights_df = bronze_flights_df

# COMMAND ----------

# MAGIC %md
# MAGIC ##Finding the real path to write fact_flights

# COMMAND ----------

silver_fact_flights_df.write \
    .mode("overwrite") \
    .parquet("dbfs:/flight-data/silver/fact_flights")

# COMMAND ----------

dbutils.fs.rm("dbfs:/flight-data/silver/fact_flights", recurse=True)

# COMMAND ----------

bronze_flights_df.count()

# COMMAND ----------

silver_fact_flights_df = bronze_flights_df

# COMMAND ----------

# MAGIC %md
# MAGIC ###ingesting data to bronze for convertion

# COMMAND ----------

silver_fact_flights_df.write \
    .mode("overwrite") \
    .parquet("dbfs:/flight-data/silver/fact_flights")

# COMMAND ----------

dbutils.fs.ls("dbfs:/flight-data/silver/fact_flights")

# COMMAND ----------

fact_df = spark.read.parquet(
    "dbfs:/flight-data/silver/fact_flights"
)

fact_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Reading generated fact raw df in silver for huge revolution

# COMMAND ----------

fact_raw_df = spark.read.parquet(
    "dbfs:/flight-data/silver/fact_flights"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ###check schema and count 

# COMMAND ----------

fact_raw_df.count()
fact_raw_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Data Type Standardization

# COMMAND ----------

bronze_flights_df = spark.read.option("header", True).csv(
    "dbfs:/FileStore/raw/flights_latest/flights_latest.csv"
)

bronze_flights_df.printSchema()
bronze_flights_df.count()

# COMMAND ----------

from pyspark.sql.functions import col, to_date, concat_ws, lpad

silver_df = bronze_flights_df.withColumn(
    "FLIGHT_DATE",
    to_date(
        concat_ws(
            "-",
            col("YEAR"),
            lpad(col("MONTH"), 2, "0"),
            lpad(col("DAY"), 2, "0")
        )
    )
)

# COMMAND ----------

silver_df = silver_df.select(
    col("FLIGHT_DATE"),

    col("AIRLINE").alias("AIRLINE_CODE"),

    col("FLIGHT_NUMBER").cast("int"),
    col("TAIL_NUMBER").cast("string"),

    col("ORIGIN_AIRPORT"),
    col("DESTINATION_AIRPORT"),

    col("DEPARTURE_DELAY").cast("int"),
    col("ARRIVAL_DELAY").cast("int"),
    col("WEATHER_DELAY").cast("int"),

    col("CANCELLED").cast("int"),
    col("DIVERTED").cast("int"),

    col("YEAR").cast("int"),
    col("MONTH").cast("int"),
    col("DAY_OF_WEEK").cast("int")
)


# COMMAND ----------

silver_df = silver_df.fillna({
    "DEPARTURE_DELAY": 0,
    "ARRIVAL_DELAY": 0,
    "WEATHER_DELAY": 0,
    "CANCELLED": 0,
    "DIVERTED": 0
})

# COMMAND ----------

silver_df = silver_df.dropna(
    subset=[
        "FLIGHT_DATE",
        "AIRLINE_CODE",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT"
    ]
)

# COMMAND ----------

silver_df = silver_df.filter(
    (col("DEPARTURE_DELAY") > -60) &
    (col("DEPARTURE_DELAY") < 1000)
)

# COMMAND ----------

from pyspark.sql.functions import when

silver_df = silver_df.withColumn(
    "IS_DELAYED",
    when(col("DEPARTURE_DELAY") > 15, 1).otherwise(0)
)

silver_df = silver_df.withColumn(
    "IS_ON_TIME",
    when(col("DEPARTURE_DELAY") <= 15, 1).otherwise(0)
)

# COMMAND ----------

silver_df.printSchema()
silver_df.count()
silver_df.display(5, False)

# COMMAND ----------

silver_df.write \
    .mode("overwrite") \
    .parquet("dbfs:/flight-data/silver/fact_flights")