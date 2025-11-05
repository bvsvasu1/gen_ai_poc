# Databricks notebook source
# MAGIC %pip install groq

# COMMAND ----------

from groq import Groq

source_table = dbutils.widgets.get("source_table")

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

source = spark.table("aionos_sandbox_catalog.poc.taxi_trips")

# COMMAND ----------

create_warehosue_context = f"""For the provided dataset {source_table}
            Identify all the measures required for data wareshouse model for lakehouse architecture and fact and dimension tables for possible measure combinations and their cardinality.
            """

llm_resp_warehouse_model = get_llm_resp(create_warehosue_context)
print(llm_resp_warehouse_model)

# COMMAND ----------

dbutils.notebook.exit(llm_resp_warehouse_model)