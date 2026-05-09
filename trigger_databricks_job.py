import os
import requests
from databricks.sdk import WorkspaceClient

def main():
    # Dane z Twoich GitHub Secrets
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    url = os.getenv("DOWNLOAD_URL")
    # Ścieżka do Twojego Volume
    target_path = "/Volumes/main/default/chess_volume/lichess_data.pgn.zst"

    w = WorkspaceClient(host=host, token=token)

    print(f"Pobieram z Lichess i przesyłam do Databricks...")

    # Pobieranie strumieniowe: dane przelatują przez RAM GitHuba do Databricks
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with w.files.upload(target_path) as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024): # 1MB bufor
                if chunk:
                    f.write(chunk)
    
    print("Sukces! Plik jest w Databricks.")

if __name__ == "__main__":
    main()