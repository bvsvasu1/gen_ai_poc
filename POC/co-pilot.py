# Databricks notebook source
# MAGIC %

# COMMAND ----------

from groq import Groq
import re
import base64
import requests
import json

# Needed to create DWH model
source_file_location = "/FileStore/tables/airplane_price_dataset.csv"

# Needed to create Databricks nootbook & jobs
token = "dapi7faec7e64db3fbd563be330e5489bb3d"
databricks_url = "https://dbc-6dda12d0-f343.cloud.databricks.com"
databricks_url = databricks_url.rstrip('/')
print(databricks_url)
workspace_path = "/Workspace/Users/srinivasu.borusu@aionos.ai/POC/dwh"

# Needed to create Databricks jobs
spark_version = "16.1.x-cpu-ml-scala2.12"
node_type_id= "i3.xlarge"


# COMMAND ----------

df = spark.read.format("csv").option("header", "true").load(source_file_location)
df.display()

# COMMAND ----------

def get_llm_resp(text):
    client = Groq(api_key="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")
    completion = client.chat.completions.create(
        model="llama-3.3-70b-versatile",
            messages=[{
            "role": "user",
            "content": text
            }],
    temperature=0,
    top_p=0,
    stream=True,
    stop=None,
    )
    output = []

    for chunk in completion:
        output.append(chunk.choices[0].delta.content or "")

    final_output = "".join(output)
    return final_output

def create_table(llm_resp):
    pattern = re.compile(r'CREATE OR REPLACE TABLE [^;]+;')

    # Find all matches in the input SQL text to fetch the CREATE TABLE statements
    list_of_create_statements = re.findall(pattern, llm_resp)

    # Print each CREATE TABLE statement
    create_statements = list()
    for statement in list_of_create_statements:
        print(statement)
        spark.sql(statement)
        create_statements.append(statement)
        print("***************************")

    create_statements_str = "\n".join(create_statements)
    return create_statements_str

def generate_pyspark_code(llm_resp):
    # Define the pattern to extract Python code (simple one-line statements and multi-line blocks)
    pattern = r"```python\n([\s\S]*?)```"

    python_code_blocks = re.findall(pattern, llm_resp)
    python_code_list = list()

    for idx, code in enumerate(python_code_blocks):
        python_code_list.append(code)
        print(code)

    python_code_str = "# Databricks notebook source\n"+"".join(python_code_list)
    return python_code_str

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
    print(resp)

def create_job(databricks_url, workspace_path, spark_version,  token):
    API_ENDPOINT = f'{databricks_url}/api/2.2/jobs/create'
    job_payload = {
        "name": "DWH Job",  # The name of the job
        "new_cluster": {
            "spark_version": spark_version,  # Define the Spark version
            "node_type_id": node_type_id,  # The type of worker node
            "num_workers": 1,  # Number of worker nodes
            "autoscale": {
                "min_workers": 1,
                "max_workers": 1
            }
        },
        "notebook_task": {
            "notebook_path": workspace_path,  # Path to the notebook to run
            "base_parameters": {}  # Optional parameters to pass to the notebook
        },
        "access_control_list": [
        {
        "user_name": "srinivasu.borusu@aionos.ai",
        "permission_level": "CAN_MANAGE"
        }
    ]}
    
    headers_ext = {"Content-Type": "application/json",
                "Authorization": "Bearer "+token}
    response = requests.post(API_ENDPOINT, headers=headers_ext, data=json.dumps(job_payload))

    print(response.content)
    resp = decode_response(response)
    print(resp)

# COMMAND ----------

# MAGIC %fs ls FileStore/tables/

# COMMAND ----------

create_warehosue_context = """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model for lakehouse architecture and fact and dimension tables for possible measure combinations and their cardinality.
            """

llm_resp_warehouse_model = get_llm_resp(create_warehosue_context)
print(llm_resp_warehouse_model)

# COMMAND ----------

create_warehosue_context = """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model for lakehouse architecture and fact and dimension tables for possible measure combinations and their cardinality.
            """

llm_resp_warehouse_model = get_llm_resp(create_warehosue_context)
print(llm_resp_warehouse_model)

#Creating the SQL code to create Facts & dimensions
create_table_context = f"""Create or replace table syntax for the fact and dimension tables in database: aionos_sandbox_catalog.default in spark SQL using delta. 
Tables should efficient and scalable and do not create index sql's and dont use clustered by and create database. 
Ensure Table names should be in lower case and database is not missed.

{llm_resp_warehouse_model}"""

syntax_create_tables = get_llm_resp(create_table_context)
print(syntax_create_tables)

#Executing code to create facts & dimensions
created_tables_string = create_table(syntax_create_tables)

create_pyspark_code_context = f"""For the below tables, create databricks pyspark notebooks to load data from the location:{source_file_location} in medallian architecture. The dimension & fact tables are already created. 
Use schema = StructType([]) to build the schema when reading from csv file. 
When writing to the table have the option: .option("mergeSchema", "true"). 
Use from pyspark.sql.functions import *. from pyspark.sql.types import *
Do not use columns which are not available in the table definitions.
The dimension tables have to be loaded using scd type 2 using merge logic.

{created_tables_string}
"""

llm_resp_pyspark_code = get_llm_resp(create_pyspark_code_context)
print(llm_resp_pyspark_code)

# COMMAND ----------

resp = create_notebook(databricks_url, workspace_path, llm_resp_pyspark_code, token)
print(resp)

# COMMAND ----------

#Creating the data warehouse model
create_warehosue_context = """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model for lakehouse architecture and fact and dimension tables for possible measure combinations and their cardinality.
            """

llm_resp_warehouse_model = get_llm_resp(create_warehosue_context)
print(llm_resp_warehouse_model)

#Creating the SQL code to create Facts & dimensions
create_table_context = f"""Create or replace table syntax for the fact and dimension tables in database: aionos_sandbox_catalog.default in spark SQL using delta. 
Tables should efficient and scalable and do not create index sql's and dont use clustered by and create database. Table names should be in lower case. Ensure the database is not missed.

{llm_resp_warehouse_model}"""

syntax_create_tables = get_llm_resp(create_table_context)
print(syntax_create_tables)

#Executing code to create facts & dimensions
created_tables_string = create_table(syntax_create_tables)

#Create pyspark code to load to DWH tables from the source file
create_pyspark_code_context = f"""For the below tables, create databricks pyspark notebooks to load data from the location:{source_file_location} in medallian architecture. The dimension & fact tables are already created. 
Use schema = StructType([]) to build the schema when reading from csv file. 
When writing to the table have the option: .option("mergeSchema", "true"). 
Use from pyspark.sql.functions import *. from pyspark.sql.types import *
Do not use columns which are not available in the table definitions.
The dimension tables have to be loaded using scd type 2 using delta merge.

{created_tables_string}
"""

llm_resp_pyspark_code = get_llm_resp(create_pyspark_code_context)
print(llm_resp_pyspark_code)

# COMMAND ----------

create_warehosue_context = """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model for lakehouse architecture and fact and dimension tables for possible measure combinations and their cardinality.
            """

#Creating the data warehouse model
llm_resp_warehouse_model = get_llm_resp(create_warehosue_context)

create_table_context = f"""Create or replace table syntax for the fact and dimension tables in database: aionos_sandbox_catalog.default in spark SQL using delta. 
Tables should efficient and scalabble and do not create index sql's. 

{llm_resp_warehouse_model}"""

syntax_create_tables = get_llm_resp(create_table_context)

created_tables_string = create_table(syntax_create_tables)

create_pyspark_code_context = f"""For the below tables, create databricks pyspark notebooks to load data from the location:{source_file_location} in medallian architecture. The dimension & fact tables are already created. 
Use schema = StructType([]) to build the schema when reading from csv file. 
When writing to the table have the option: .option("mergeSchema", "true"). 
Use from pyspark.sql.functions import *. from pyspark.sql.types import *
Do not use columns which are not available in the table definitions.
The dimension tables have to be loaded using scd type 2.

{created_tables_string}
"""

llm_resp_pyspark_code = get_llm_resp(create_pyspark_code_context)
print(llm_resp_pyspark_code)

# COMMAND ----------

# from groq import Groq

# client = Groq(api_key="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")
# completion = client.chat.completions.create(
#     model="llama-3.3-70b-versatile",
#     messages=[
#         {
#             "role": "user",
#             "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
#             Identify all the measures required for data wareshouse model for lakehouse architecture and fact and dimension tables for possible measure combinations and their cardinality.
#             """
#         }
#     ],
#     temperature=0,
#     max_tokens=2000,
#     top_p=0,
#     stream=True,
#     stop=None,
# )

# # Initialize an empty list to accumulate the chunks
# output = []

# for chunk in completion:
#     # Append the chunk content to the list
#     output.append(chunk.choices[0].delta.content or "")

# # Join the list of strings into one complete string
# final_output = "".join(output)

# print(final_output)

# COMMAND ----------

# text = f"""Create or replace table syntax for the fact and dimension tables in database: aionos_sandbox_catalog.default in spark SQL using delta. 
# Tables should efficient and scalabble and do not create index sql's. 

# {final_output}"""

# COMMAND ----------

# text = """Create if not exists table syntax for the fact and dimension tables in database: aionos_sandbox_catalog.default in spark SQL using delta which is efficient and scalabble and do not create index sql's. 

# Based on the provided Airplane Price Dataset, I'll outline the measures required for a data warehouse model in a lakehouse architecture, along with possible fact and dimension tables, measure combinations, and their cardinality.

# **Measures:**

# 1. **Price**: The price of the airplane.
# 2. **Yearly Price Change**: The change in price of the airplane from one year to another.
# 3. **Average Price**: The average price of airplanes by manufacturer, model, or year.
# 4. **Total Sales**: The total number of airplanes sold.
# 5. **Sales Revenue**: The total revenue generated from airplane sales.
# 6. **Price per Pound**: The price of the airplane per pound of its maximum takeoff weight.
# 7. **Range per Dollar**: The range of the airplane per dollar of its price.

# **Fact Tables:**

# 1. **Airplane Sales Fact Table**:
# 	* Grain: Individual airplane sales
# 	* Measures: Total Sales, Sales Revenue, Price
# 	* Dimensions: Airplane Model, Manufacturer, Year, Engine Type, Location
# 2. **Airplane Price History Fact Table**:
# 	* Grain: Airplane price history
# 	* Measures: Price, Yearly Price Change
# 	* Dimensions: Airplane Model, Manufacturer, Year
# 3. **Airplane Specifications Fact Table**:
# 	* Grain: Airplane specifications
# 	* Measures: Maximum Takeoff Weight, Range, Cruise Speed
# 	* Dimensions: Airplane Model, Manufacturer

# **Dimension Tables:**

# 1. **Airplane Model Dimension Table**:
# 	* Attributes: Model Name, Model Description, Manufacturer
# 	* Cardinality: 100-200 unique models
# 2. **Manufacturer Dimension Table**:
# 	* Attributes: Manufacturer Name, Country, Description
# 	* Cardinality: 20-50 unique manufacturers
# 3. **Year Dimension Table**:
# 	* Attributes: Year, Quarter, Month
# 	* Cardinality: 10-20 unique years
# 4. **Engine Type Dimension Table**:
# 	* Attributes: Engine Type, Engine Description
# 	* Cardinality: 10-20 unique engine types
# 5. **Location Dimension Table**:
# 	* Attributes: Location, Country, Region
# 	* Cardinality: 100-200 unique locations

# **Possible Measure Combinations:**

# 1. **Average Price by Manufacturer and Year**: Average price of airplanes by manufacturer and year.
# 2. **Total Sales by Airplane Model and Location**: Total number of airplanes sold by model and location.
# 3. **Sales Revenue by Engine Type and Year**: Total revenue generated from airplane sales by engine type and year.
# 4. **Price per Pound by Airplane Model and Year**: Price of airplanes per pound of their maximum takeoff weight by model and year.
# 5. **Range per Dollar by Airplane Model and Engine Type**: Range of airplanes per dollar of their price by model and engine type.

# **Cardinality:**

# 1. **Airplane Model**: 100-200 unique models
# 2. **Manufacturer**: 20-50 unique manufacturers
# 3. **Year**: 10-20 unique years
# 4. **Engine Type**: 10-20 unique engine types
# 5. **Location**: 100-200 unique locations
# 6. **Airplane Sales**: 10,000-50,000 unique sales records
# 7. **Airplane Price History**: 1,000-5,000 unique price history records
# 8. **Airplane Specifications**: 100-500 unique specification records

# Note: The cardinality estimates are rough and based on the assumption that the dataset contains a moderate number of unique values for each dimension and fact table.

# This data warehouse model can be used to support various analytics and business intelligence use cases, such as:

# * Analyzing airplane sales trends by manufacturer, model, and location
# * Identifying the most profitable airplane models and engine types
# * Comparing the prices of different airplane models and manufacturers
# * Evaluating the performance of airplanes based on their specifications and sales data

# The lakehouse architecture can be used to store and process the data in a scalable and flexible manner, allowing for the integration of additional data sources and the use of advanced analytics and machine learning techniques."""

# COMMAND ----------

# from groq import Groq

# client = Groq(api_key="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")
# completion = client.chat.completions.create(
#     model="llama-3.3-70b-versatile",
#     messages=[
#         {
#             "role": "user",
#             "content": text
#         }
#     ],
#     temperature=0,
#     max_tokens=2000,
#     top_p=0,
#     stream=True,
#     stop=None,
# )

# # Initialize an empty list to accumulate the chunks
# output = []

# for chunk in completion:
#     # Append the chunk content to the list
#     output.append(chunk.choices[0].delta.content or "")

# # Join the list of strings into one complete string
# final_output = "".join(output)

# print(final_output)

# COMMAND ----------

# import re

# pattern = re.compile(r'CREATE OR REPLACE TABLE [^;]+;')

# # Find all matches in the input SQL text
# create_table_statements = re.findall(pattern, final_output)

# # Print each CREATE TABLE statement
# notebooks = list()
# for statement in create_table_statements:
#     print(statement)
#     spark.sql(statement)
#     notebooks.append(statement)
#     print("***************************")

# notebooks_str = "\n".join(notebooks)

# COMMAND ----------

df = spark.read.csv("/FileStore/tables/airplane_price_dataset.csv", header=True, inferSchema=True)

# COMMAND ----------

# notebooks = f"""For the below tables, create databricks pyspark notebooks to load data from the location:/FileStore/tables/airplane_price_dataset.csv in medallian architecture. The dimension & fact tables are already created. 
# Use schema = StructType([]) to build the schema when reading from csv file. 
# When writing to the table have the option: .option("mergeSchema", "true"). 
# Use from pyspark.sql.functions import *. from pyspark.sql.types import *
# Do not use columns which are not available in the table definitions.
# The dimension tables have to be loaded using scd type 2.

# {notebooks_str}
# """

# COMMAND ----------

# from groq import Groq

# client = Groq(api_key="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")
# completion = client.chat.completions.create(
#     model="llama-3.3-70b-versatile",
#     messages=[
#         {
#             "role": "user",
#             "content": notebooks
#         }
#     ],
#     temperature=0,
#     top_p=0,
#     stream=True,
#     stop=None,
# )

# # Initialize an empty list to accumulate the chunks
# output = []

# for chunk in completion:
#     # Append the chunk content to the list
#     output.append(chunk.choices[0].delta.content or "")

# # Join the list of strings into one complete string
# final_output = "".join(output)

# print(final_output)

# COMMAND ----------

# import re
# # Define the pattern to extract Python code (simple one-line statements and multi-line blocks)
# pattern = r"```python\n([\s\S]*?)```"

# python_code_blocks = re.findall(pattern, final_output)
# python_code_list = list()

# for idx, code in enumerate(python_code_blocks):
#     python_code_list.append(code)
#     print(code)


# python_code = "# Databricks notebook source\n"+"".join(python_code_list)

# COMMAND ----------

# token = "dapi7faec7e64db3fbd563be330e5489bb3d"

# COMMAND ----------

# import requests
# import json

# COMMAND ----------

# import base64

# databricks_url = "https://"+spark.conf.get("spark.databricks.workspaceUrl")
# API_ENDPOINT = f'{databricks_url}/api/2.0/workspace/import'
# print(API_ENDPOINT)

# workspace_path = "/Workspace/Users/srinivasu.borusu@aionos.ai/POC/dwh"

# encoded_python_code = base64.b64encode(python_code.encode('utf-8')).decode('utf-8')


# payload = json.dumps({
#     "path": workspace_path,
#     "format": "SOURCE",  # Format should be SOURCE for Python code
#     "language": "PYTHON",
#     "content": encoded_python_code,  # The Python code content
#     "overwrite": "true"
# })

# headers_ext = {"Content-Type": "application/json",
#                "Authorization": "Bearer "+token}

# response = requests.post(
#     f'{API_ENDPOINT}',
#     headers=headers_ext,
#     data=payload
# )

# print(response.content)
# decoded_content = response.content.decode('utf-8')
# resp = json.loads(decoded_content)
# print(resp)

# COMMAND ----------

API_ENDPOINT = f'{databricks_url}/api/2.2/jobs/create'
print(API_ENDPOINT)
job_payload = {
    "name": "DWH Job",  # The name of the job
    "new_cluster": {
        "spark_version": "16.1.x-cpu-ml-scala2.12",  # Define the Spark version
        "node_type_id": "i3.xlarge",  # The type of worker node
        "num_workers": 1,  # Number of worker nodes
        "autoscale": {
            "min_workers": 1,
            "max_workers": 1
        }
    },
    "notebook_task": {
        "notebook_path": workspace_path,  # Path to the notebook to run
        "base_parameters": {}  # Optional parameters to pass to the notebook
    },
    "access_control_list": [
    {
      "user_name": "srinivasu.borusu@aionos.ai",
      "permission_level": "CAN_MANAGE"
    }
  ]
}

response = requests.post(API_ENDPOINT, headers=headers_ext, data=json.dumps(job_payload))

print(response.content)
decoded_content = response.content.decode('utf-8')
resp = json.loads(decoded_content)
print(resp)

# COMMAND ----------

# headers_ext = {"Content-Type": "application/json",
#                "Authorization": "Bearer "+token}

# data = {}
# API_ENDPOINT = 'https://dbc-6dda12d0-f343.cloud.databricks.com/api/2.1/clusters/list'
# r = requests.get(API_ENDPOINT, headers=headers_ext)
# print(r.content)
# decoded_content = r.content.decode('utf-8')
# resp = json.loads(decoded_content)
# print(resp)

# COMMAND ----------

import base64

token = "dapi7faec7e64db3fbd563be330e5489bb3d"
databricks_url = "https://"+spark.conf.get("spark.databricks.workspaceUrl")
API_ENDPOINT = f'{databricks_url}/api/2.0/workspace/import'
print(API_ENDPOINT)

workspace_path = "/Workspace/Users/srinivasu.borusu@aionos.ai/POC/dwh"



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
decoded_content = response.content.decode('utf-8')
resp = json.loads(decoded_content)
print(resp)

# COMMAND ----------

def load():
    """Use only when user query is related to Data Ingestion or Data Transfer."""
    #api_token = dbutils.secrets.get(scope="my_scope", key="databricks-token")
    api_url = 'https://dbc-6dda12d0-f343.cloud.databricks.com/api/2.0/jobs/run-now'
    headers = {
    'Authorization': f'Bearer dapi708af0c0fd7748c12eab1bc327a1605e',
    'Content-Type': 'application/json'
    }
    job_params = {"source_table":"aionos_sandbox_catalog.poc.taxi_trips"}
    payload = {
    'job_id': '884078723865549', "notebook_params":job_params}
    try:
        response = requests.post(api_url, headers=headers, json=payload)
        response.raise_for_status()  # Raise an error for HTTP error responses
        return response.json()  # Return response data
    except requests.exceptions.RequestException as e:
        print(f"Error triggering job: {e}")
        return None

# COMMAND ----------

import json
import requests

def load():
    """Use only when user query is related to Data Ingestion or Data Transfer."""
    #api_token = dbutils.secrets.get(scope="my_scope", key="databricks-token")
    api_url = 'https://dbc-6dda12d0-f343.cloud.databricks.com/api/2.2/jobs/run-now'
    headers = {
    'Authorization': f'Bearer dapi708af0c0fd7748c12eab1bc327a1605e',
    'Content-Type': 'application/json'
    }
    job_params = {"source_table":"aionos_sandbox_catalog.poc.taxi_trips"}
    payload = {
    "job_id": "884078723865549", "job_parameters":job_params}
    try:
        response = requests.post(api_url, headers=headers, data=json.dumps(payload))
        response.raise_for_status()  # Raise an error for HTTP error responses
        return response.json()  # Return response data
    except requests.exceptions.RequestException as e:
        print(f"Error triggering job: {e}")
        return None

load()

# COMMAND ----------

import json
import requests

def check_run_status(databricks_url, run_id):
    api_url = f"{databricks_url}/api/2.0/jobs/runs/get-output?run_id="
    print(api_url)
    headers = {
    'Authorization': f'Bearer dapi708af0c0fd7748c12eab1bc327a1605e',
    'Content-Type': 'application/json'
    }

    while True:
        response = requests.get(api_url+str(run_id), headers=headers)
        decoded_content = response.content.decode('utf-8')
        response_json = json.loads(decoded_content)
        if response_json['metadata']['state']['life_cycle_state'] in ['PENDING', 'RUNNING']:
            continue
        elif response_json['metadata']['state']['life_cycle_state'] in ['SKIPPED','INTERNAL_ERROR']:
            return "There has been error, please retry"
        elif response_json['metadata']['state']['result_state'] in ['FAILED','CANCELED']:
            return "There has been error, please retry"
        elif response_json['metadata']['state']['result_state'] == 'SUCCESS':
            return response_json['notebook_output']['result']

# COMMAND ----------

resp = check_run_status("https://dbc-6dda12d0-f343.cloud.databricks.com", 596399732820887 )
print(resp)

# COMMAND ----------

from databricks.sdk import WorkspaceClient

# Initialize the WorkspaceClient
w = WorkspaceClient()

# Function to check the status of a job run
def check_run_status(run_id):
    run = w.jobs.get_run(run_id)
    state = run['state']['life_cycle_state']
    result_state = run['state'].get('result_state', 'N/A')
    
    if state in ['PENDING', 'RUNNING']:
        return "Job is still running."
    elif state in ['SKIPPED', 'INTERNAL_ERROR']:
        return "There has been an error, please retry."
    elif result_state in ['FAILED', 'CANCELED']:
        return "There has been an error, please retry."
    elif result_state == 'SUCCESS':
        return "Job completed successfully."
    else:
        return f"Job is in an unknown state: {state}"

# Example usage
run_id = 596399732820887
status = check_run_status(run_id)
print(status)

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# Function to check the status of a job run and get the output
def check_run_status_and_output(run_id):
    run = w.jobs.get_run(run_id)
    state = run.state.life_cycle_state
    result_state = getattr(run.state, 'result_state', 'N/A')
    output = w.jobs.get_run_output(run_id)
    
    if state in ['PENDING', 'RUNNING']:
        return "Job is still running."
    elif state in ['SKIPPED', 'INTERNAL_ERROR']:
        return "There has been an error, please retry."
    elif result_state in ['FAILED', 'CANCELED']:
        return "There has been an error, please retry."
    elif result_state == 'SUCCESS':
        output = w.jobs.get_run_output(run_id)
        return output['notebook_output']['result']
    else:
        return f"Job is in an unknown state: {state}"

# Example
run_id = 1065696794927899
status_and_output = check_run_status_and_output(run_id)
print(status_and_output)

# COMMAND ----------


from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# Function to check the status of a job run and get the output
def check_run_status_and_output(run_id):
    run = w.jobs.get_run(run_id)
    state = run.state.life_cycle_state
    result_state = getattr(run.state, 'result_state', 'N/A')
    
    while True:
        if state in ['PENDING', 'RUNNING']:
            continue
        elif state in ['SKIPPED', 'INTERNAL_ERROR']:
            return "There has been an error, please retry."
        elif str(result_state) in ['RunResultState.FAILED', 'RunResultState.CANCELED']:
            return "There has been an error, please retry."
        elif str(result_state) == 'RunResultState.SUCCESS':
            output = w.jobs.get_run_output(run_id)
            return output.notebook_output.result
        else:
            return f"Job is in an unknown state: {state}"

# Example
run_id = 1065696794927899
status_and_output = check_run_status_and_output(run_id)
print(status_and_output)