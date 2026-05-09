import os
import requests
import sys
from databricks.sdk import WorkspaceClient

def main():
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    # Ścieżka MUSI zaczynać się od /Volumes/ (bez dbfs:)
    target_path = os.getenv("DATABRICKS_PATH")

    w = WorkspaceClient(host=host, token=token)

    print(f"Most GHA: {download_url} -> {target_path}")

    try:
        # Pobieramy strumień z Lichess
        with requests.get(download_url, stream=True) as r:
            r.raise_for_status()
            
            # Otwieramy strumień zapisu w Databricks
            # overwrite=True pozwoli wznowić/nadpisać w razie błędu
            with w.dbfs.open(target_path, write=True, overwrite=True) as f:
                print("Transfer w toku...")
                count = 0
                for chunk in r.iter_content(chunk_size=1024 * 1024): # 1MB
                    if chunk:
                        f.write(chunk)
                        count += 1
                        if count % 100 == 0:
                            print(f"Przesłano: {count} MB")

        print("Sukces! Plik jest w Databricks.")
    except Exception as e:
        print(f"Błąd podczas transferu: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()