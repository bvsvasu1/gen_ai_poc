# Databricks notebook source
# Import necessary libraries
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Create a SparkSession
spark = SparkSession.builder.appName("Medallion Architecture").getOrCreate()

# Define the schema for the CSV file
schema = StructType([
    StructField("airplane_model", StringType(), True),
    StructField("model_description", StringType(), True),
    StructField("manufacturer", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("quarter", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("engine_type", StringType(), True),
    StructField("engine_description", StringType(), True),
    StructField("location", StringType(), True),
    StructField("country", StringType(), True),
    StructField("region", StringType(), True),
    StructField("total_sales", IntegerType(), True),
    StructField("sales_revenue", DoubleType(), True),
    StructField("price", DoubleType(), True),
    StructField("max_takeoff_weight", DoubleType(), True),
    StructField("range", DoubleType(), True),
    StructField("cruise_speed", DoubleType(), True)
])

# Load the CSV file into a DataFrame
df = spark.read.csv("/FileStore/tables/airplane_price_dataset.csv", header=True, schema=schema)

# Load the dimension tables using SCD Type 2
# Airplane Model Dimension
airplane_model_dim = df.select("airplane_model", "model_description", "manufacturer").distinct()
airplane_model_dim = airplane_model_dim.withColumn("effective_date", current_date())
airplane_model_dim = airplane_model_dim.withColumn("expiration_date", lit(None).cast(StringType()))
airplane_model_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_model_dim")

# Manufacturer Dimension
manufacturer_dim = df.select("manufacturer", "country", "description").distinct()
manufacturer_dim = manufacturer_dim.withColumn("effective_date", current_date())
manufacturer_dim = manufacturer_dim.withColumn("expiration_date", lit(None).cast(StringType()))
manufacturer_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.manufacturer_dim")

# Year Dimension
year_dim = df.select("year", "quarter", "month").distinct()
year_dim = year_dim.withColumn("effective_date", current_date())
year_dim = year_dim.withColumn("expiration_date", lit(None).cast(StringType()))
year_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.year_dim")

# Engine Type Dimension
engine_type_dim = df.select("engine_type", "engine_description").distinct()
engine_type_dim = engine_type_dim.withColumn("effective_date", current_date())
engine_type_dim = engine_type_dim.withColumn("expiration_date", lit(None).cast(StringType()))
engine_type_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.engine_type_dim")

# Location Dimension
location_dim = df.select("location", "country", "region").distinct()
location_dim = location_dim.withColumn("effective_date", current_date())
location_dim = location_dim.withColumn("expiration_date", lit(None).cast(StringType()))
location_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.location_dim")

# Load the fact tables
# Airplane Sales Fact
airplane_sales_fact = df.select("airplane_model", "manufacturer", "year", "engine_type", "location", "total_sales", "sales_revenue", "price")
airplane_sales_fact.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_sales_fact")

# Airplane Price History Fact
airplane_price_history_fact = df.select("airplane_model", "manufacturer", "year", "price")
airplane_price_history_fact = airplane_price_history_fact.withColumn("yearly_price_change", lag("price", 1).over(Window.partitionBy("airplane_model").orderBy("year")))
airplane_price_history_fact.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_price_history_fact")

# Airplane Specifications Fact
airplane_specifications_fact = df.select("airplane_model", "manufacturer", "max_takeoff_weight", "range", "cruise_speed")
airplane_specifications_fact.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_specifications_fact")