# Databricks notebook source
import requests
import json
import base64
import re

# COMMAND ----------

databricks_url = dbutils.widgets.get("databricks_url")
workspace_path = dbutils.widgets.get("workspace_path")
llm_resp_python_code = dbutils.widgets.get("llm_resp_python_code")
token = "dapi7faec7e64db3fbd563be330e5489bb3d"

# COMMAND ----------

# def process_code_block(text):
#     # Extract everything after ```python
#     #code_match = re.search(r'```python\n(.*)```', text, re.DOTALL)
#     pattern = r"```python\n([\s\S]*?)```"
#     python_code_match = re.search(r'```python(.*?)```', text, re.DOTALL)

#     if python_code_match:
#         python_code = python_code_match.group(1).strip()
#         print(python_code)
#     else:
#         print("No Python code found in the text.")

#     return python_code

def generate_pyspark_code(llm_resp):
    # Define the pattern to extract Python code (simple one-line statements and multi-line blocks)
    pattern = r"```python\n([\s\S]*?)```"

    python_code_blocks = re.findall(pattern, llm_resp)
    python_code_list = list()

    for idx, code in enumerate(python_code_blocks):
        python_code_list.append(code)
        print(code)
    python_code = "# Databricks notebook source\n"+"".join(python_code_list)
    return python_code

def decode_response(response):
    decoded_content = response.content.decode('utf-8')
    resp = json.loads(decoded_content)
    return resp

def create_notebook(databricks_url, workspace_path, python_code_str, token):
    #databricks_url = "https://"+spark.conf.get("spark.databricks.workspaceUrl")
    API_ENDPOINT = f'{databricks_url}/api/2.0/workspace/import'
    print(API_ENDPOINT)

    encoded_python_code = base64.b64encode(python_code_str.encode('utf-8')).decode('utf-8')


    payload = json.dumps({
        "path": workspace_path,
        "format": "SOURCE",  # Format should be SOURCE for Python code
        "language": "PYTHON",
        "content": encoded_python_code,  # The Python code content
        "overwrite": "true"
    })

    headers_ext = {"Content-Type": "application/json",
                "Authorization": "Bearer "+token}

    response = requests.post(
        f'{API_ENDPOINT}',
        headers=headers_ext,
        data=payload
    )

    print(response.content)
    resp = decode_response(response)
    return resp

# COMMAND ----------

print(llm_resp_python_code)

# COMMAND ----------

python_code_str = generate_pyspark_code(llm_resp_python_code)
print(python_code_str)
resp = create_notebook(databricks_url, workspace_path, python_code_str, token)
print(resp)

# COMMAND ----------

dbutils.notebook.exit(resp)

# COMMAND ----------

# # import re
# # def process_code_block(text):
# #     # Extract everything after ```python
# #     #code_match = re.search(r'```python\n(.*)```', text, re.DOTALL)
# #     python_code_match = re.search(r'```python(.*?)```', text, re.DOTALL)

# #     if python_code_match:
# #         python_code = python_code_match.group(1).strip()
# #     else:
# #         print("No Python code found in the text.")
# #     return python_code

# # def extract_python_code(text):
# #     match = re.search(r'```python(.*?)```', text, re.DOTALL)
# #     if match:
# #         extracted_code = match.group(1).strip()
# #         return extracted_code
# #     else:
# #         print("No Python code found.")

# import re

# def extract_python_code(text):
#     match = re.search(r'```python\n(.*?)```', text, re.DOTALL)
#     if match:
#         extracted_code = match.group(1).strip()
#         formatted_code = '\n'.join(line.strip() for line in extracted_code.split('\n'))
#         return formatted_code
#     else:
#         return "No Python code found."
    
# text = """Here's a Databricks PySpark notebook to load data from the CSV file into the dimension and fact tables using the Medallion architecture.```python# Import necessary librariesfrom pyspark.sql.functions import *from pyspark.sql.types import *# Define schema for the CSV fileschema = StructType([    StructField("trip_id", StringType(), True),    StructField("pickup_location", StringType(), True),    StructField("dropoff_location", StringType(), True),    StructField("pickup_timestamp", StringType(), True),    StructField("dropoff_timestamp", StringType(), True),    StructField("trip_duration", IntegerType(), True),    StructField("distance_traveled", DoubleType(), True),    StructField("fare_amount", DoubleType(), True),    StructField("payment_method", StringType(), True),    StructField("driver_id", StringType(), True),    StructField("pickup_date", StringType(), True),    StructField("dropoff_date", StringType(), True),    StructField("driver_name", StringType(), True),    StructField("driver_rating", IntegerType(), True),    StructField("payment_method_name", StringType(), True),    StructField("location_name", StringType(), True),    StructField("latitude", DoubleType(), True),    StructField("longitude", DoubleType(), True)])# Load data from CSV filedf = spark.read.csv("/FileStore/tables/airplane_price_dataset.csv", header=True, schema=schema)# Load data into dim_date table using SCD Type 2dim_date_df = df.select("pickup_date").distinct()dim_date_df = dim_date_df.withColumn("date_key", col("pickup_date"))dim_date_df = dim_date_df.withColumn("day_of_week", dayofweek(col("pickup_date")))dim_date_df = dim_date_df.withColumn("month", month(col("pickup_date")))dim_date_df = dim_date_df.withColumn("quarter", quarter(col("pickup_date")))dim_date_df = dim_date_df.withColumn("year", year(col("pickup_date")))# Merge data into dim_date tabledim_date_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_date")# Load data into dim_location table using SCD Type 2dim_location_df = df.select("location_name", "latitude", "longitude").distinct()dim_location_df = dim_location_df.withColumn("location_id", monotonically_increasing_id())# Merge data into dim_location tabledim_location_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_location")# Load data into dim_driver table using SCD Type 2dim_driver_df = df.select("driver_id", "driver_name", "driver_rating").distinct()dim_driver_df = dim_driver_df.withColumn("driver_id", col("driver_id"))# Merge data into dim_driver tabledim_driver_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_driver")# Load data into dim_payment_method table using SCD Type 2dim_payment_method_df = df.select("payment_method_name").distinct()dim_payment_method_df = dim_payment_method_df.withColumn("payment_method_id", monotonically_increasing_id())# Merge data into dim_payment_method tabledim_payment_method_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_payment_method")# Load data into fact_taxi_trips tablefact_taxi_trips_df = df.select("trip_id", "pickup_location", "dropoff_location", "pickup_timestamp", "dropoff_timestamp", "trip_duration", "distance_traveled", "fare_amount", "payment_method", "driver_id")# Merge data into fact_taxi_trips tablefact_taxi_trips_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.fact_taxi_trips")```Note: The above code assumes that the CSV file has the same structure as the dimension and fact tables. Also, the `monotonically_increasing_id()` function is used to generate unique IDs for the dimension tables. If you want to use a different method to generate IDs, you can modify the code accordingly.Also, note that the `SCD Type 2` loading is a complex process and the above code is a simplified version of it. In a real-world scenario, you would need to handle the history of changes, effective dates, and expiration dates for each record in the dimension tables."""
# print(extract_python_code(text))

# COMMAND ----------

# text = """Here's a Databricks PySpark notebook to load data from the CSV file into the dimension and fact tables using the Medallion architecture.```python# Import necessary librariesfrom pyspark.sql.functions import *from pyspark.sql.types import *# Define schema for the CSV fileschema = StructType([    StructField("trip_id", StringType(), True),    StructField("pickup_location", StringType(), True),    StructField("dropoff_location", StringType(), True),    StructField("pickup_timestamp", StringType(), True),    StructField("dropoff_timestamp", StringType(), True),    StructField("trip_duration", IntegerType(), True),    StructField("distance_traveled", DoubleType(), True),    StructField("fare_amount", DoubleType(), True),    StructField("payment_method", StringType(), True),    StructField("driver_id", StringType(), True),    StructField("pickup_date", StringType(), True),    StructField("dropoff_date", StringType(), True),    StructField("driver_name", StringType(), True),    StructField("driver_rating", IntegerType(), True),    StructField("payment_method_name", StringType(), True),    StructField("location_name", StringType(), True),    StructField("latitude", DoubleType(), True),    StructField("longitude", DoubleType(), True)])# Load data from CSV filedf = spark.read.csv("/FileStore/tables/airplane_price_dataset.csv", header=True, schema=schema)# Load data into dim_date table using SCD Type 2dim_date_df = df.select("pickup_date").distinct()dim_date_df = dim_date_df.withColumn("date_key", col("pickup_date"))dim_date_df = dim_date_df.withColumn("day_of_week", dayofweek(col("pickup_date")))dim_date_df = dim_date_df.withColumn("month", month(col("pickup_date")))dim_date_df = dim_date_df.withColumn("quarter", quarter(col("pickup_date")))dim_date_df = dim_date_df.withColumn("year", year(col("pickup_date")))# Merge data into dim_date tabledim_date_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_date")# Load data into dim_location table using SCD Type 2dim_location_df = df.select("location_name", "latitude", "longitude").distinct()dim_location_df = dim_location_df.withColumn("location_id", monotonically_increasing_id())# Merge data into dim_location tabledim_location_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_location")# Load data into dim_driver table using SCD Type 2dim_driver_df = df.select("driver_id", "driver_name", "driver_rating").distinct()dim_driver_df = dim_driver_df.withColumn("driver_id", col("driver_id"))# Merge data into dim_driver tabledim_driver_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_driver")# Load data into dim_payment_method table using SCD Type 2dim_payment_method_df = df.select("payment_method_name").distinct()dim_payment_method_df = dim_payment_method_df.withColumn("payment_method_id", monotonically_increasing_id())# Merge data into dim_payment_method tabledim_payment_method_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.dim_payment_method")# Load data into fact_taxi_trips tablefact_taxi_trips_df = df.select("trip_id", "pickup_location", "dropoff_location", "pickup_timestamp", "dropoff_timestamp", "trip_duration", "distance_traveled", "fare_amount", "payment_method", "driver_id")# Merge data into fact_taxi_trips tablefact_taxi_trips_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("aionos_sandbox_catalog.default.fact_taxi_trips")```Note: The above code assumes that the CSV file has the same structure as the dimension and fact tables. Also, the `monotonically_increasing_id()` function is used to generate unique IDs for the dimension tables. If you want to use a different method to generate IDs, you can modify the code accordingly.Also, note that the `SCD Type 2` loading is a complex process and the above code is a simplified version of it. In a real-world scenario, you would need to handle the history of changes, effective dates, and expiration dates for each record in the dimension tables."""
# match = re.search(r'python#\s*(.*)', text, re.DOTALL)

# if match:
#     code = match.group(1)

#     # Ensure proper formatting: adding newlines before keywords, fixing spacing
#     code = re.sub(r'(\bimport\b|\bfrom\b|\bdf\b|\bStructType\b|\bStructField\b|\bcol\b|\bwrite\.format\b)', r'\n\1', code)
#     code = re.sub(r'(?<!\n)(#)', r'\n\1', code)  # Ensure comments start on new lines
#     code = re.sub(r'(\))\s*#', r'\1\n#', code)  # Ensure comments don't get squashed with code
#     code = re.sub(r'(\w)(=)', r'\1 =', code)  # Ensure space around equal signs
#     code = re.sub(r'(\))(\w)', r'\1 \2', code)  # Ensure space after closing parenthesis

#     print(code.strip())  # Print the cleaned-up code

# COMMAND ----------

# import re

# text = """Your input text here"""  # Replace with your actual input text

# # Extract the Python code portion
# match = re.search(r'python#\s*(.*)', text, re.DOTALL)

# if match:
#     code = match.group(1)

#     # Ensure proper formatting: adding newlines before keywords, fixing spacing
#     code = re.sub(r'(\bimport\b|\bfrom\b|\bdf\b|\bStructType\b|\bStructField\b|\bcol\b|\bwrite\.format\b)', r'\n\1', code)
#     code = re.sub(r'(?<!\n)(#)', r'\n\1', code)  # Ensure comments start on new lines
#     code = re.sub(r'(\))\s*#', r'\1\n#', code)  # Ensure comments don't get squashed with code
#     code = re.sub(r'(\w)(=)', r'\1 =', code)  # Ensure space around equal signs
#     code = re.sub(r'(\))(\w)', r'\1 \2', code)  # Ensure space after closing parenthesis

#     print(code.strip())  # Print the cleaned-up code