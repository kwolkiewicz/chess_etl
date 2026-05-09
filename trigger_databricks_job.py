import os
import requests
import sys

def main():
    host = os.getenv("DATABRICKS_HOST").rstrip('/')
    token = os.getenv("DATABRICKS_TOKEN")
    
    download_url = os.getenv("DOWNLOAD_URL")
    db_path = os.getenv("DATABRICKS_PATH")

    print(f"Zlecam zadanie do Databricks (Universal Serverless)...")

    # Maksymalnie uproszczony payload bez definicji środowisk i klastrów
    payload = {
        "run_name": "GHA_Direct_Pull_Final",
        "tasks": [
            {
                "task_key": "download_task",
                # Usuwamy environment_key i new_cluster
                # W wielu środowiskach Serverless to wystarczy, by system sam dobrał zasoby
                "spark_python_task": {
                    "python_file": "/Workspace/Users/konrad.wolkiewicz@o2.pl/inzynierka/chess_etl/download_file.py",
                    "parameters": [download_url, db_path]
                }
            }
        ]
    }

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    response = requests.post(f"{host}/api/2.1/jobs/runs/submit", json=payload, headers=headers)

    if response.status_code == 200:
        run_id = response.json().get("run_id")
        print(f"Sukces! Zadanie wystartowało.")
        print(f"ID uruchomienia: {run_id}")
        print(f"Monitoruj tutaj: {host}/#job/{run_id}")
    else:
        print(f"Błąd API Databricks ({response.status_code}): {response.text}")
        sys.exit(1)

if __name__ == "__main__":
    main()