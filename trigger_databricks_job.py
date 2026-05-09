import os
import requests
import sys
import io
from databricks.sdk import WorkspaceClient

class StreamAdapter(io.RawIOBase):
    """Adapter zamieniający strumień requests na obiekt plikopodobny"""
    def __init__(self, response):
        self.iterator = response.iter_content(chunk_size=1024 * 1024)
        self.leftover = b''
        self.count = 0

    def readable(self):
        return True

    def readinto(self, b):
        try:
            chunk = self.leftover or next(self.iterator)
        except StopIteration:
            return 0  # Koniec danych
        
        n = len(chunk)
        if len(b) < n:
            b[:len(b)] = chunk[:len(b)]
            self.leftover = chunk[len(b):]
            return len(b)
        else:
            b[:n] = chunk
            self.leftover = b''
            self.count += 1
            if self.count % 100 == 0:
                print(f"Przesłano: {self.count} MB...")
            return n

def main():
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")
    download_url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH")

    w = WorkspaceClient(host=host, token=token)

    print(f"Transfer SDK Wrapped Stream: Lichess -> GHA -> Databricks")

    try:
        with requests.get(download_url, stream=True, timeout=60) as r:
            r.raise_for_status()
            
            # Opakowujemy strumień w adapter
            stream_file = StreamAdapter(r)
            
            # Teraz SDK dostaje obiekt, który ma metody plikowe (readinto, readable)
            w.files.upload(target_path, contents=stream_file)
        
        print("Sukces! Plik został przetransferowany.")

    except Exception as e:
        print(f"Błąd transferu: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()