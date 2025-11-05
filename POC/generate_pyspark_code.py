# Databricks notebook source
# MAGIC %pip install groq

# COMMAND ----------

from groq import Groq

created_tables_string = dbutils.widgets.get("created_tables_string")
source_file_location = dbutils.widgets.get("source_file_location")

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

# COMMAND ----------

create_pyspark_code_context = f"""For the below tables, create databricks pyspark notebooks to load data from the location:{source_file_location} in medallian architecture. The dimension & fact tables are already created. 
Use schema = StructType([]) to build the schema when reading from csv file. 
When writing to the table have the option: .option("mergeSchema", "true"). 
Use from pyspark.sql.functions import *. from pyspark.sql.types import *
Make sure to not use columns which are not available in the table definitions.
The dimension tables have to be loaded using scd type 2 using merge logic.

{created_tables_string}
"""

llm_resp_pyspark_code = get_llm_resp(create_pyspark_code_context)
print(llm_resp_pyspark_code)

# COMMAND ----------

dbutils.notebook.exit(llm_resp_pyspark_code)