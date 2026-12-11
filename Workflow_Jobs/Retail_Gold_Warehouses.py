# Upgrade Databricks SDK to the latest version and restart Python to see updated packages
%pip install --upgrade databricks-sdk==0.70.0
%restart_python

from databricks.sdk.service.jobs import JobSettings as Job


Retail_Gold_Warehouse = Job.from_dict(
    {
        "name": "Retail_Gold_Warehouse",
        "tasks": [
            {
                "task_key": "Load_Gold_Dimensions",
                "notebook_task": {
                    "notebook_path": "/Workspace/retail_catalog/03_Silver_to_Gold/01_Gold_Dimensions_Load",
                    "base_parameters": {
                        "batch_id": "{{job.parameters.run_id}}",
                    },
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Load_Gold_Facts",
                "depends_on": [
                    {
                        "task_key": "Load_Gold_Dimensions",
                    },
                ],
                "notebook_task": {
                    "notebook_path": "/Workspace/retail_catalog/03_Silver_to_Gold/02_Gold_Facts_Load",
                    "base_parameters": {
                        "batch_id": "{{job.parameters.run_id}}",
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
                "name": "run_mode",
                "default": "INCREMENTAL",
            },
        ],
        "performance_target": "PERFORMANCE_OPTIMIZED",
    }
)

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
w.jobs.reset(new_settings=Retail_Gold_Warehouse, job_id=25675999138430)
# or create a new job using: w.jobs.create(**Retail_Gold_Warehouse.as_shallow_dict())
