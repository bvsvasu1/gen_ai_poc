# Databricks notebook source
pip install fastapi uvicorn groq

# COMMAND ----------

from fastapi import FastAPI
from groq import Groq

app = FastAPI()
client = Groq(api_key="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")

@app.post("/generateResponse")
async def generate_response():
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
        max_tokens=2000,
        top_p=0.1,
        stream=True,
        stop=None,
    )

    response = ""
    for chunk in completion:
        response += chunk.choices[0].delta.content or ""
    
    return {"response": response}
    

# COMMAND ----------

await generate_response()

# COMMAND ----------

from fastapi import FastAPI
from groq import Groq

app = FastAPI()
client = Groq(api_key="")

@app.post("/generateResponse")
async def generate_response():
    completion = client.chat.completions.create(
        model="llama-3.3-70b-versatile",
        messages=[
            {
                "role": "user",
                "content": """https://www.kaggle.com/datasets/asinow/airplane-price-dataset/data
                """
            }
        ],
        temperature=0.1,
        max_tokens=2000,
        top_p=0.1,
        stream=True,
        stop=None,
    )

    response = ""
    for chunk in completion:
        response += chunk.choices[0].delta.content or ""
    
    return {"response": response}
    