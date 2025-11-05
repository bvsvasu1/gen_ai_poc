# Databricks notebook source
# Import necessary libraries
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# Create a SparkSession
spark = SparkSession.builder.appName("Airplane Price Dataset").getOrCreate()

# Define the schema for the CSV file
schema = StructType([
    StructField("model_name", StringType(), True),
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
    StructField("cruise_speed", DoubleType(), True),
    StructField("yearly_price_change", DoubleType(), True)
])

# Load the CSV file
df = spark.read.csv("/FileStore/tables/airplane_price_dataset.csv", header=True, schema=schema)

# Load data into dimension tables using SCD Type 2
# Manufacturer Dim
manufacturer_dim = df.select("manufacturer").distinct()
manufacturer_dim = manufacturer_dim.withColumn("manufacturer_name", col("manufacturer"))
manufacturer_dim = manufacturer_dim.withColumn("country", lit("USA"))  # Assuming country is USA for all manufacturers
manufacturer_dim = manufacturer_dim.withColumn("description", lit("Manufacturer Description"))  # Assuming description is the same for all manufacturers
manufacturer_dim = manufacturer_dim.select("manufacturer_name", "country", "description")
manufacturer_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.manufacturer_dim")

# Airplane Model Dim
airplane_model_dim = df.select("model_name", "model_description", "manufacturer").distinct()
airplane_model_dim = airplane_model_dim.withColumn("model_name", col("model_name"))
airplane_model_dim = airplane_model_dim.withColumn("model_description", col("model_description"))
airplane_model_dim = airplane_model_dim.withColumn("manufacturer", col("manufacturer"))
airplane_model_dim = airplane_model_dim.select("model_name", "model_description", "manufacturer")
airplane_model_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_model_dim")

# Year Dim
year_dim = df.select("year", "quarter", "month").distinct()
year_dim = year_dim.withColumn("year", col("year"))
year_dim = year_dim.withColumn("quarter", col("quarter"))
year_dim = year_dim.withColumn("month", col("month"))
year_dim = year_dim.select("year", "quarter", "month")
year_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.year_dim")

# Engine Type Dim
engine_type_dim = df.select("engine_type").distinct()
engine_type_dim = engine_type_dim.withColumn("engine_type", col("engine_type"))
engine_type_dim = engine_type_dim.withColumn("engine_description", lit("Engine Description"))  # Assuming description is the same for all engine types
engine_type_dim = engine_type_dim.select("engine_type", "engine_description")
engine_type_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.engine_type_dim")

# Location Dim
location_dim = df.select("location", "country", "region").distinct()
location_dim = location_dim.withColumn("location", col("location"))
location_dim = location_dim.withColumn("country", col("country"))
location_dim = location_dim.withColumn("region", col("region"))
location_dim = location_dim.select("location", "country", "region")
location_dim.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.location_dim")

# Load data into fact tables
# Airplane Sales Fact
airplane_sales_fact = df.select("model_name", "manufacturer", "year", "engine_type", "location", "total_sales", "sales_revenue", "price")
airplane_sales_fact = airplane_sales_fact.withColumn("airplane_model", col("model_name"))
airplane_sales_fact = airplane_sales_fact.withColumn("manufacturer", col("manufacturer"))
airplane_sales_fact = airplane_sales_fact.withColumn("year", col("year"))
airplane_sales_fact = airplane_sales_fact.withColumn("engine_type", col("engine_type"))
airplane_sales_fact = airplane_sales_fact.withColumn("location", col("location"))
airplane_sales_fact = airplane_sales_fact.select("airplane_model", "manufacturer", "year", "engine_type", "location", "total_sales", "sales_revenue", "price")
airplane_sales_fact.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_sales_fact")

# Airplane Price History Fact
airplane_price_history_fact = df.select("model_name", "manufacturer", "year", "price", "yearly_price_change")
airplane_price_history_fact = airplane_price_history_fact.withColumn("airplane_model", col("model_name"))
airplane_price_history_fact = airplane_price_history_fact.withColumn("manufacturer", col("manufacturer"))
airplane_price_history_fact = airplane_price_history_fact.withColumn("year", col("year"))
airplane_price_history_fact = airplane_price_history_fact.withColumn("price", col("price"))
airplane_price_history_fact = airplane_price_history_fact.withColumn("yearly_price_change", col("yearly_price_change"))
airplane_price_history_fact = airplane_price_history_fact.select("airplane_model", "manufacturer", "year", "price", "yearly_price_change")
airplane_price_history_fact.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_price_history_fact")

# Airplane Specifications Fact
airplane_specifications_fact = df.select("model_name", "manufacturer", "max_takeoff_weight", "range", "cruise_speed")
airplane_specifications_fact = airplane_specifications_fact.withColumn("airplane_model", col("model_name"))
airplane_specifications_fact = airplane_specifications_fact.withColumn("manufacturer", col("manufacturer"))
airplane_specifications_fact = airplane_specifications_fact.withColumn("max_takeoff_weight", col("max_takeoff_weight"))
airplane_specifications_fact = airplane_specifications_fact.withColumn("range", col("range"))
airplane_specifications_fact = airplane_specifications_fact.withColumn("cruise_speed", col("cruise_speed"))
airplane_specifications_fact = airplane_specifications_fact.select("airplane_model", "manufacturer", "max_takeoff_weight", "range", "cruise_speed")
airplane_specifications_fact.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("aionos_sandbox_catalog.default.airplane_specifications_fact")