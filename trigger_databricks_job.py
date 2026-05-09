import os
import requests
import sys

def main():
    # Pobieranie hosta i tokena (usuwamy ukośnik z końca hosta jeśli jest)
    host = os.getenv("DATABRICKS_HOST").rstrip('/')
    token = os.getenv("DATABRICKS_TOKEN")
    
    download_url = os.getenv("DOWNLOAD_URL")
    db_path = os.getenv("DATABRICKS_PATH")

    print(f"Zlecam zadanie do Databricks (Tryb Serverless)...")

    # W Serverless nie definiujemy klastra. Databricks sam go dobierze.
    payload = {
        "run_name": "GHA_Direct_Pull_Serverless",
        "tasks": [
            {
                "task_key": "download_task",
                # 'Default' to standardowe środowisko serverless w Databricks
                "environment_key": "Default",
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

    # Wysyłamy żądanie do API
    response = requests.post(f"{host}/api/2.1/jobs/runs/submit", json=payload, headers=headers)

    if response.status_code == 200:
        run_id = response.json().get("run_id")
        print(f"Sukces! Zadanie Serverless wystartowało.")
        print(f"ID uruchomienia: {run_id}")
        print(f"Link do monitorowania: {host}/#job/{run_id}")
    else:
        print(f"Błąd API Databricks ({response.status_code}): {response.text}")
        sys.exit(1)

if __name__ == "__main__":
    main()