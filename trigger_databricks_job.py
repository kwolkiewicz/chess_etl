import os
import requests
import base64
import sys

def main():
    host = os.getenv("DATABRICKS_HOST").rstrip('/')
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH").replace("dbfs:", "")

    print(f"Transfer Multi-Part: Lichess -> GHA -> Databricks")
    
    headers = {"Authorization": f"Bearer {token}"}

    try:
        # 1. Otwieramy strumień zapisu (Handle)
        # Używamy DBFS API 2.0, które jest "pancerne"
        start_res = requests.post(
            f"{host}/api/2.0/dbfs/create",
            json={"path": f"dbfs:{target_path}", "overwrite": True},
            headers=headers
        )
        start_res.raise_for_status()
        handle = start_res.json()['handle']

        # 2. Pobieramy z Lichess i wysyłamy paczki
        with requests.get(download_url, stream=True, timeout=60) as r:
            r.raise_for_status()
            
            count = 0
            # Paczki po 512KB są najbezpieczniejsze dla RAM i API
            for chunk in r.iter_content(chunk_size=512 * 1024):
                if chunk:
                    # Kodujemy paczkę do Base64 (wymóg DBFS API)
                    data_b64 = base64.b64encode(chunk).decode('utf-8')
                    
                    add_res = requests.post(
                        f"{host}/api/2.0/dbfs/add-block",
                        json={"handle": handle, "data": data_b64},
                        headers=headers
                    )
                    add_res.raise_for_status()
                    
                    count += 0.5 # bo 512KB
                    if count % 10 == 0:
                        print(f"Przesłano: {int(count)} MB...")

        # 3. Zamykamy strumień
        requests.post(
            f"{host}/api/2.0/dbfs/close",
            json={"handle": handle},
            headers=headers
        ).raise_for_status()

        print("Sukces! Transfer zakończony.")

    except Exception as e:
        print(f"Błąd transferu: {e}")
        # Próba zamknięcia uchwytu w razie awarii
        try: requests.post(f"{host}/api/2.0/dbfs/close", json={"handle": handle}, headers=headers)
        except: pass
        sys.exit(1)

if __name__ == "__main__":
    main()