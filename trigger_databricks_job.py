import os
import requests
import sys
from databricks.sdk import WorkspaceClient

def main():
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH")

    w = WorkspaceClient(host=host, token=token)

    print(f"Transfer SDK Stream: Lichess -> GHA -> Databricks")

    # Funkcja pomocnicza - generator, który czyta z Lichess kawałkami
    def content_generator():
        with requests.get(download_url, stream=True, timeout=60) as r:
            r.raise_for_status()
            count = 0
            for chunk in r.iter_content(chunk_size=1024 * 1024): # 1 MB
                if chunk:
                    yield chunk
                    count += 1
                    if count % 100 == 0:
                        print(f"Przesłano: {count} MB...")

    try:
        # Metoda upload() w nowym SDK przyjmuje iterator jako 'contents'
        # To jest najbardziej "koszerne" rozwiązanie dla Unity Catalog
        w.files.upload(target_path, contents=content_generator())
        
        print("Sukces! Plik został w całości przetransferowany.")

    except Exception as e:
        print(f"Błąd transferu: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()