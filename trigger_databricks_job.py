import os
import requests
import sys
from urllib.parse import quote

def main():
    host = os.getenv("DATABRICKS_HOST").rstrip('/')
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    
    # Czyścimy ścieżkę i upewniamy się, że jest poprawnie zakodowana w URL
    raw_path = os.getenv("DATABRICKS_PATH", "").replace("dbfs:", "")
    if not raw_path.startswith('/'):
        raw_path = '/' + raw_path
    
    # Ważne: ścieżka w URL musi być zakodowana (np. spacje, znaki specjalne)
    encoded_path = quote(raw_path)
    api_url = f"{host}/api/2.1/unity-catalog/files{encoded_path}"

    print(f"Most Raw-HTTP: Lichess -> GHA -> Databricks")
    print(f"Cel: {raw_path}")

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/octet-stream",
    }

    try:
        # 1. Otwieramy strumień z Lichess
        with requests.get(download_url, stream=True, timeout=60) as r:
            r.raise_for_status()
            
            # 2. Wysyłamy strumień bezpośrednio do Databricks przez PUT
            # requests automatycznie użyje 'Transfer-Encoding: chunked'
            # co pozwoli przesłać 100GB bez ładowania do RAM
            response = requests.put(
                api_url,
                data=r.iter_content(chunk_size=1024 * 1024), # 1MB kawałki
                headers=headers,
                timeout=None # Transfer może trwać godzinami
            )

        if response.status_code in [200, 201]:
            print("Sukces! Plik został przetransferowany bez dodatkowych uprawnień.")
        else:
            print(f"Błąd API ({response.status_code}): {response.text}")
            sys.exit(1)

    except Exception as e:
        print(f"Błąd transferu: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()