# Databricks notebook source
import re

llm_resp = dbutils.widgets.get("llm_resp")

# COMMAND ----------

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

# COMMAND ----------

created_tables_string = create_table(llm_resp)

# COMMAND ----------

dbutils.notebook.exit(created_tables_string)