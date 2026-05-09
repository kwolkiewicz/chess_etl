import os
import sys
from databricks.sdk import WorkspaceClient

def main():
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    
    # Inicjalizacja klienta
    w = WorkspaceClient(host=host, token=token)

    print("Zlecam zadanie do Databricks...")

    # Definiujemy strukturę zadania jako czysty słownik Pythona
    # To eliminuje błędy z importowaniem klas typu BaseClusterInfo
    task_config = {
        "task_key": "download_task",
        "new_cluster": {
            "spark_version": "14.3.x-scala2.12",
            "node_type_id": "Standard_DS3_v2",
            "num_workers": 0,
            "custom_tags": {"ResourceClass": "SingleNode"}
        },
        "spark_python_task": {
            "python_file": "/Workspace/Users/konrad.wolkiewicz@o2.pl/inzynierka/chess_etl/download_file.py",
            "parameters": [
                os.getenv("DOWNLOAD_URL"),
                os.getenv("DATABRICKS_PATH")
            ]
        }
    }

    try:
        # Przekazujemy listę słowników do parametru tasks
        run_now = w.jobs.submit(
            run_name="GHA_Direct_Pull",
            tasks=[task_config]
        ).bind(w)

        print(f"Sukces! Zadanie wystartowało.")
        print(f"ID uruchomienia: {run_now.run_id}")
        print(f"Monitoruj tutaj: {host}/#job/{run_now.run_id}")
        
    except Exception as e:
        print(f"Błąd API: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()