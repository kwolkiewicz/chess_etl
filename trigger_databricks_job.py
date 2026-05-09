import os
import sys
import requests
from databricks.sdk import WorkspaceClient

# Ten wrapper to Twój 'pancerz' - pobiera dane z sieci i od razu oddaje je do Databricks
class StreamWrapper:
    def __init__(self, response):
        self.response = response
        self.iterator = response.iter_content(chunk_size=1024 * 1024) # 1MB na raz

    def read(self, size=-1):
        try:
            # SDK Databricks będzie wołać tę metodę, żeby pobrać kolejny kawałek
            return next(self.iterator)
        except StopIteration:
            return b""

def main():
    url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH")
    
    # Czyścimy ścieżkę - dla Volumes musi być /Volumes/katalog/schema/volume/plik
    if target_path and target_path.startswith("dbfs:"):
        target_path = target_path.replace("dbfs:", "")

    w = WorkspaceClient()

    print(f"Inicjalizacja przesyłu bezpośrednio do Volumes (Omijam DBFS Root)...")
    print(f"Cel: {target_path}")

    try:
        # Otwieramy strumień z Lichess
        with requests.get(url, stream=True, timeout=60) as r:
            r.raise_for_status()
            
            # Tworzymy nasz streamer
            payload = StreamWrapper(r)
            
            # Ta funkcja w SDK 2026 potrafi przyjąć obiekt ze sterowaniem 'read'
            # Dzięki temu 30GB płynie przez RAM bez dotykania dysku na GitHubie
            w.files.upload(target_path, content=payload, overwrite=True)
            
        print(f"--- SUKCES! Plik wylądował w {target_path} ---")

    except Exception as e:
        print(f"KRYTYCZNY BŁĄD: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()