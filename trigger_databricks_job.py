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
                new_cluster=jobs.BaseClusterInfo(
                    spark_version="14.3.x-scala2.12",
                    node_type_id="Standard_DS3_v2", # To jest standardowy typ w darmowej wersji
                    num_workers=0, # 0 oznacza tryb Single Node (oszczędność zasobów)
                    custom_tags={"ResourceClass": "SingleNode"}
                ),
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