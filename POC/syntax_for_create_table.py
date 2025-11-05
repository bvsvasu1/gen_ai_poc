# Databricks notebook source
# MAGIC %pip install groq

# COMMAND ----------

from groq import Groq

source_promt = dbutils.widgets.get("source_promt")
catalog = dbutils.widgets.get("catalog")
database = dbutils.widgets.get("database")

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

create_table_context = f"""Create or replace table syntax for the fact and dimension tables in database: {catalog}.{database} in spark SQL using delta. 
Tables should efficient and scalable and do not create index sql's and dont use clustered by and create database. 
Ensure Table names should be in lower case and database is not missed.

{source_promt}"""

syntax_create_tables = get_llm_resp(create_table_context)
print(syntax_create_tables)

# COMMAND ----------

dbutils.notebook.exit(syntax_create_tables)