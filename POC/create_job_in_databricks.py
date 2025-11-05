# Databricks notebook source
import requests
import json


# COMMAND ----------

databricks_url = dbutils.widgets.get("databricks_url")
workspace_path = dbutils.widgets.get("workspace_path")
token = "dapi7faec7e64db3fbd563be330e5489bb3d"

# COMMAND ----------

def create_job(databricks_url, workspace_path, token):
    API_ENDPOINT = f'{databricks_url}/api/2.2/jobs/create'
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
    ]}
    
    headers_ext = {"Content-Type": "application/json",
                "Authorization": "Bearer "+token}
    
    response = requests.post(API_ENDPOINT, headers=headers_ext, data=json.dumps(job_payload))

    print(response.content)
    decoded_content = response.content.decode('utf-8')
    resp = json.loads(decoded_content)
    return resp

# COMMAND ----------

resp = create_job(databricks_url, workspace_path, token)
print(resp)

# COMMAND ----------

dbutils.notebook.exit(resp)