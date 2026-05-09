import os
import sys
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

def main():
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    
    w = WorkspaceClient(host=host, token=token)

    print("Zlecam zadanie do Databricks...")

    try:
        # Używamy BaseClusterInfo zamiast environments
        run_now = w.jobs.submit(
            run_name="GHA_Direct_Pull",
            tasks=[
                jobs.SubmitTask(
                    task_key="download_task",
                    # To stworzy mały, tymczasowy klaster tylko dla tego zadania
                    new_cluster=jobs.BaseClusterInfo(
                        spark_version="14.3.x-scala2.12",
                        node_type_id="Standard_DS3_v2", # Standard dla Azure, zmień jeśli używasz AWS/GCP
                        num_workers=0,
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
        ).bind(w)

        print(f"Sukces! Zadanie wystartowało pomyślnie.")
        print(f"ID uruchomienia: {run_now.run_id}")
        print(f"Monitoruj postęp tutaj: {host}/#job/{run_now.run_id}")
        
    except Exception as e:
        print(f"Błąd podczas wywoływania API: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()