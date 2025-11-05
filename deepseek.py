# Databricks notebook source
from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="deepseek-r1-distill-llama-70b",
    messages=[
        {
            "role": "user",
            "content": """
            For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data), create a datawarehouse model. Create as many fact tables as possible. 
            """
        }
    ],
    temperature=0,
    max_tokens=2000,
    top_p=0,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="deepseek-r1-distill-llama-70b",
    messages=[
        {
            "role": "user",
            "content": """Act as a Data Modeling Architect and design a comprehensive Data Warehouse model optimized for a Lakehouse architecture. Your goal is to create multiple fact tables for all possible measures in the source dataset, define relationships between fact and dimension tables, specify constraints, and determine the cardinality between tables.
            For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data), follow these detailed steps:
            1) Identify Fact Tables: Extract all possible quantitative (measurable) data points and create appropriate fact tables. Specify the granularity of each fact table.
            2) Identify Dimension Tables: Extract descriptive attributes to create dimension tables, ensuring they support analytical queries effectively.
            3) Define Relationships: Clearly define how fact and dimension tables relate, including primary and foreign keys.
            4) Set Constraints: Specify necessary constraints such as primary keys, foreign keys, uniqueness, and not-null conditions.
            5) Determine Cardinality: Define the cardinality (1:1, 1:M, M:M) between all related tables.
            Suggest Optimizations: Propose indexing, partitioning, or any performance improvements suited for a Lakehouse architecture.Generate SQL Schema (Optional): Provide a sample SQL schema with table definitions based on your model.
            "Ensure the model supports analytical workloads efficiently and is optimized for scalability in a Lakehouse architecture."
            """
        }
    ],
    temperature=0,
    max_tokens=2000,
    top_p=0,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="deepseek-r1-distill-llama-70b",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model and create multiple fact tables for reporting purposes.Z
            
            """
        }
    ],
    temperature=0,
    max_tokens=2000,
    top_p=0,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="deepseek-r1-distill-llama-70b",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model and create multiple fact tables for analyzing all aspects of the measures.
            
            """
        }
    ],
    temperature=0,
    max_tokens=2000,
    top_p=0,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="deepseek-r1-distill-llama-70b",
    messages=[
        {
            "role": "user",
            "content": """Act as a data modelling architect to create a data warehouse model for lakehouse architecture, create more than 4 facts tables based on all measures possible and realted dimensional tables, relationships between tables, constraints and what is the cardinality between the tables.
            For the below data:
            https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            """
        }
    ],
    temperature=0,
    max_tokens=2000,
    top_p=0,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")
