import os
import requests
import sys

def main():
    host = os.getenv("DATABRICKS_HOST").rstrip('/')
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH")

    print(f"Transfer Ultra-Light: Lichess -> GHA -> Databricks")

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/octet-stream"
    }

    try:
        # requests.get z stream=True nie ładuje pliku do RAM
        with requests.get(download_url, stream=True, timeout=30) as r:
            r.raise_for_status()
            
            # Wysyłamy surowy strumień bajtów przez PUT
            # To zużywa stałą, minimalną ilość RAM (kilkanaście MB)
            response = requests.put(
                f"{host}/api/2.1/unity-catalog/files{target_path}",
                data=r.iter_content(chunk_size=512 * 1024), # Mniejszy chunk: 512KB
                headers=headers,
                timeout=None # Pozwalamy na długi transfer
            )

        if response.status_code in [200, 201]:
            print("Sukces! Plik przesłany pomyślnie.")
        else:
            print(f"Błąd API ({response.status_code}): {response.text}")
            sys.exit(1)

    except Exception as e:
        print(f"Błąd podczas przesyłania: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()