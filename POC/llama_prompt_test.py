# Databricks notebook source
from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": "https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data\n Can you create data warehouse model? relationships between tables, Facts, dimensions, cardinality"
        }
    ],
    temperature=1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": "https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data\nCan you create data warehouse model? relationships between tables, Facts, dimensions, cardinality"
        }
    ],
    temperature=0.1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": "https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data\nCan you create data warehouse model? relationships between tables, Facts, dimensions, cardinality"
        }
    ],
    temperature=0.1,
    max_completion_tokens=1024,
    top_p=0.1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            create a data warehouse model for a Data engineer?
            relationships between tables, Facts, dimensions, cardinality"""
        }
    ],
    temperature=1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            create a data warehouse model for a Data engineer?
            The model should mention what kind of schema is it using, types of facts & dimensions, and what is the cardinality between the tables."""
        }
    ],
    temperature=1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            create a data warehouse model for a Data engineer?
            schema, relationships between tables, types of facts & dimensions, and what is the cardinality between the tables."""
        }
    ],
    temperature=1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            create a data warehouse model for lakehouse for a Data engineer?
            schema, relationships between tables, types of facts & dimensions, and what is the cardinality between the tables."""
        }
    ],
    temperature=1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            create a data warehouse model for lakehouse architecture for a Data engineer?
            schema, relationships between tables, types of facts & dimensions, constraints and what is the cardinality between the tables."""
        }
    ],
    temperature=1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            create a data warehouse model for lakehouse architecture for a Data engineer?
            schema, relationships between tables, types of facts & dimensions, constraints and what is the cardinality between the tables."""
        }
    ],
    temperature=0.1,
    max_completion_tokens=1024,
    top_p=1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            create a data warehouse model for lakehouse architecture for a Data engineer?
            schema, relationships between tables, types of facts & dimensions, constraints and what is the cardinality between the tables."""
        }
    ],
    temperature=0.1,
    max_tokens=1300,
    top_p=0.1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """Act as a data modelling architect to create a data warehouse model for lakehouse architecture.
            Provide schema, relationships between tables, types of facts & dimensions, constraints and what is the cardinality between the tables.
            For the below data:
            https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            """
        }
    ],
    temperature=0.1,
    max_tokens=1300,
    top_p=0.1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """Act as a data modelling architect to create a data warehouse model for lakehouse architecture, provide multiple facts and dimensions, relationships between tables, types of facts & dimensions, constraints and what is the cardinality between the tables.
            For the below data:
            https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            """
        }
    ],
    temperature=0.1,
    max_tokens=1500,
    top_p=0.1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """Act as a data modelling architect to create a data warehouse model for lakehouse architecture, provide multiple facts and dimensions, relationships between tables, types of facts & dimensions, constraints and what is the cardinality between the tables, lakehouse architecture.
            For the below data:
            https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            """
        }
    ],
    temperature=0.1,
    max_tokens=1300,
    top_p=0.1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """Act as a data modelling architect to create a data warehouse model for lakehouse architecture, provide multiple facts for all measures and dimensions, relationships between tables, types of facts & dimensions, constraints and what is the cardinality between the tables.
            For the below data:
            https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
            """
        }
    ],
    temperature=0.1,
    max_tokens=1500,
    top_p=0.1,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """Act as a data modelling architect to create a data warehouse model for lakehouse architecture, create facts tables based on all measures possible and realted dimensional tables, relationships between tables, constraints and what is the cardinality between the tables.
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


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """Act as a data modelling architect to create a data warehouse model for lakehouse architecture, for measures create fact tables , relationships between tables, constraints and what is the cardinality between the tables.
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


# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model.
            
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
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model for lakehouse architecture and fact tables for possible measure combinations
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
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model for lakehouse architecture and fact tables for possible measure combinations and their cardinality.
            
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
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/umerhaddii/tesla-stock-data-2025/data)
            Identify all the measures required for data wareshouse model.
            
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



# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify all the measures required for data wareshouse model.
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

df = spark.read.format("parquet".load('s3://{location}'))

# COMMAND ----------

from groq import Groq

client = Groq(api_key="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")
completion = client.chat.completions.create(
    model="llama-3.3-70b-versatile",
    messages=[
        {
            "role": "user",
            "content": """For the provided dataset (https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data)
            Identify every fact table based on above dataset required for data wareshouse model. 
            """
        }
    ],
    temperature=0,
    top_p=0,
    stream=True,
    stop=None,
)

for chunk in completion:
    print(chunk.choices[0].delta.content or "", end="")


# COMMAND ----------

