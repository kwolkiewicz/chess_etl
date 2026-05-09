import os
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

def main():
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    
    w = WorkspaceClient(host=host, token=token)

    run_now = w.jobs.submit(
        run_name="GHA_Direct_Pull",
        tasks=[
            jobs.RunTask(
                task_key="download_task",
                existing_cluster_id="7474659255348433",
                spark_python_task=jobs.SparkPythonTask(
                    python_file="/Workspace/Users/konrad.wolkiewicz@o2.pl/inzynierka/chess_etl/download_file.py",
                    parameters=[
                        os.getenv("DOWNLOAD_URL"),
                        os.getenv("DATABRICKS_PATH")
                    ]
                )
            )
        ]
    )

if __name__ == "__main__":
    main()