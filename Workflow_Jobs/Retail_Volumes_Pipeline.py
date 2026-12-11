# Upgrade Databricks SDK to the latest version and restart Python to see updated packages
%pip install --upgrade databricks-sdk==0.70.0
%restart_python

from databricks.sdk.service.jobs import JobSettings as Job


Retail_Volumes_Pipeline = Job.from_dict(
    {
        "name": "Retail_Volumes_Pipeline",
        "tasks": [
            {
                "task_key": "Get_Volume_Params",
                "notebook_task": {
                    "notebook_path": "/Workspace/retail_catalog/00_Orchestration/01_Get_Source_Parameter",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Volumes_To_Bronze",
                "depends_on": [
                    {
                        "task_key": "Get_Volume_Params",
                    },
                ],
                "notebook_task": {
                    "notebook_path": "/Workspace/retail_catalog/01_Bronze_Ingestion/02_Volume_Files_to_Bronze",
                    "base_parameters": {
                        "batch_id": "{{job.parameters.run_id}}",
                    },
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Bronze_To_Silver_Files",
                "depends_on": [
                    {
                        "task_key": "Volumes_To_Bronze",
                    },
                ],
                "notebook_task": {
                    "notebook_path": "/Workspace/retail_catalog/02_Bronze_to_Silver/02_Silver_Feeds_Reconciliation",
                    "base_parameters": {
                        "batch_id": "{{job.parameters.run_id}}",
                        "table_parameters": "{{tasks.Get_Volume_Params.values.table_parameters}}",
                    },
                    "source": "WORKSPACE",
                },
            },
        ],
        "queue": {
            "enabled": True,
        },
        "parameters": [
            {
                "name": "run_id",
                "default": "{{job.start_time.timestamp_ms}}",
            },
            {
                "name": "source_system",
                "default": "SRC_VOLUME",
            },
            {
                "name": "run_mode",
                "default": "INCREMENTAL",
            },
        ],
        "performance_target": "PERFORMANCE_OPTIMIZED",
    }
)

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
w.jobs.reset(new_settings=Retail_Volumes_Pipeline, job_id=802722016759979)
# or create a new job using: w.jobs.create(**Retail_Volumes_Pipeline.as_shallow_dict())
