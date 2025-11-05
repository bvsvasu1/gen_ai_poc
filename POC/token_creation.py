# Databricks notebook source
import base64
import json
import requests

databricks_url = "https://"+spark.conf.get("spark.databricks.workspaceUrl")
API_ENDPOINT = f'{databricks_url}/api/2.0/token/create'
print(API_ENDPOINT)

payload = json.dumps({
  "lifetime_seconds": 300,
  "comment": "string"
})

# headers_ext = {"Content-Type": "application/json",
#                "Authorization": "Bearer "+token}

response = requests.post(
    f'{API_ENDPOINT}',
    data=payload
)

print(response.content)
decoded_content = response.content.decode('utf-8')
resp = json.loads(decoded_content)
print(resp)

# COMMAND ----------

def get_aws_databricks_token():
    """
    Gets an AWS IAM authentication token for Databricks.
    """
    client = boto3.client("sts")
    oidc_token = client.get_federation_token(Name="databricks")["Credentials"]["SessionToken"]
    return oidc_token
aws_token = get_aws_databricks_token()

# COMMAND ----------

import requests
import json
import boto3

# Step 1: Get AWS IAM Role Token (OIDC)
def get_aws_databricks_token():
    """
    Gets an AWS IAM authentication token for Databricks.
    """
    client = boto3.client("sts")
    oidc_token = client.get_federation_token(Name="databricks")["Credentials"]["SessionToken"]
    return oidc_token

# Step 2: Use AWS IAM Token to Create a Databricks PAT
def create_databricks_token(databricks_url):
    aws_token = get_aws_databricks_token()

    API_ENDPOINT = f"{databricks_url}/api/2.0/token/create"

    payload = json.dumps({
        "comment": "AWS-generated Databricks Token",
        "lifetime_seconds": 3600  # Token valid for 1 hour
    })

    headers = {
        "Authorization": f"Bearer {aws_token}",
        "Content-Type": "application/json"
    }

    response = requests.post(API_ENDPOINT, headers=headers, data=payload)

    if response.status_code == 200:
        databricks_token = response.json().get("token_value")
        print("Databricks Token:", databricks_token)
        return databricks_token
    else:
        print("Error:", response.text)
        return None

# Step 3: Run the function with your Databricks AWS URL
databricks_url = "https://dbc-6dda12d0-f343.cloud.databricks.com/"
databricks_token = create_databricks_token(databricks_url)


# COMMAND ----------

print(databricks_token)