import os
import requests
import sys

def main():
    host = os.getenv("DATABRICKS_HOST").rstrip('/')
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    # Ważne: ścieżka do Volume musi zaczynać się od /Volumes/
    target_path = os.getenv("DATABRICKS_PATH")

    print(f"Inicjuję transfer: Lichess -> GHA -> Databricks Volume")

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/octet-stream"
    }

    # Pobieramy strumień z Lichess
    with requests.get(download_url, stream=True) as r:
        r.raise_for_status()
        
        # Wysyłamy strumień bezpośrednio do Databricks przy użyciu metody PUT
        # Databricks API Files (Unity Catalog) wspiera przesyłanie strumieniowe przez PUT
        response = requests.put(
            f"{host}/api/2.1/unity-catalog/files{target_path}",
            data=r.iter_content(chunk_size=1024 * 1024), # Przesyłaj kawałkami po 1MB
            headers=headers
        )

    if response.status_code in [200, 201]:
        print("Sukces! Plik został przesłany do Databricks.")
    else:
        print(f"Błąd transferu ({response.status_code}): {response.text}")
        sys.exit(1)

if __name__ == "__main__":
    main()