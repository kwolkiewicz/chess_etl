import os
import requests
import sys

def main():
    # Pobieramy i czyścimy hosta
    host = os.getenv("DATABRICKS_HOST").rstrip('/')
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    
    # Czyścimy ścieżkę: usuwamy 'dbfs:' jeśli tam jest i upewniamy się, że zaczyna się od /
    raw_path = os.getenv("DATABRICKS_PATH", "")
    target_path = raw_path.replace("dbfs:", "")
    if not target_path.startswith('/'):
        target_path = '/' + target_path

    print(f"Transfer Ultra-Light: Lichess -> GHA -> Databricks")
    print(f"Cel: {target_path}")

    # API endpoint dla Unity Catalog Files
    api_url = f"{host}/api/2.1/unity-catalog/files{target_path}"

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/octet-stream"
    }

    try:
        # stream=True dla oszczędności RAM
        with requests.get(download_url, stream=True, timeout=60) as r:
            r.raise_for_status()
            
            # Używamy PUT do przesłania strumienia
            # iter_content zapewnia, że nie ładujemy 100GB do pamięci
            response = requests.put(
                api_url,
                data=r.iter_content(chunk_size=1024 * 1024), # 1MB kawałki
                headers=headers,
                timeout=None
            )

        if response.status_code in [200, 201]:
            print("Sukces! Plik został przesłany.")
        else:
            print(f"Błąd API ({response.status_code}): {response.text}")
            sys.exit(1)

    except Exception as e:
        print(f"Błąd krytyczny: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()