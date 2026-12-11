# Upgrade Databricks SDK to the latest version and restart Python to see updated packages
%pip install --upgrade databricks-sdk==0.70.0
%restart_python

from databricks.sdk.service.jobs import JobSettings as Job


Retail_Master_Orchestrator = Job.from_dict(
    {
        "name": "Retail_Master_Orchestrator",
        "tasks": [
            {
                "task_key": "Source_To_Silver_Supabase",
                "run_job_task": {
                    "job_id": 339200545927754,
                    "job_parameters": {
                        "run_id": "{{job.run_id}}",
                    },
                },
            },
            {
                "task_key": "Source_To_Silver_Volumes",
                "run_job_task": {
                    "job_id": 802722016759979,
                    "job_parameters": {
                        "run_id": "{{job.run_id}}",
                    },
                },
            },
            {
                "task_key": "Silver_To_Gold",
                "depends_on": [
                    {
                        "task_key": "Source_To_Silver_Supabase",
                    },
                    {
                        "task_key": "Source_To_Silver_Volumes",
                    },
                ],
                "run_job_task": {
                    "job_id": 25675999138430,
                    "job_parameters": {
                        "run_id": "{{job.run_id}}",
                    },
                },
            },
            {
                "task_key": "Refresh_Retail_Dashboard",
                "depends_on": [
                    {
                        "task_key": "Silver_To_Gold",
                    },
                ],
                "dashboard_task": {
                    "subscription": {
                        "attachment": {
                            "page_attachment": {
                            },
                        },
                    },
                    "dashboard_id": "01f1ee6ed56812f8b89e136cd77621a4",
                },
            },
        ],
        "queue": {
            "enabled": True,
        },
        "parameters": [
            {
                "name": "run_mode",
                "default": "INCREMENTAL",
            },
        ],
        "environments": [
            {
                "environment_key": "dbt-default",
                "spec": {
                    "dependencies": [
                        "dbt-databricks>=1.0.0,<2.0.0",
                    ],
                    "environment_version": "6",
                },
            },
        ],
    }
)

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
w.jobs.reset(new_settings=Retail_Master_Orchestrator, job_id=298156067157602)
# or create a new job using: w.jobs.create(**Retail_Master_Orchestrator.as_shallow_dict())
