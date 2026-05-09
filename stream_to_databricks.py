import base64
import requests
from databricks.sdk import WorkspaceClient
import os
def main():
    url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH")
    w = WorkspaceClient()
    with requests.get(url, stream=True, timeout=30) as r:
        if r.status_code == 200:
            create_response = w.dbfs.create(target_path, overwrite=True)
            handle = create_response.handle

            downloaded = 0
            for chunk in r.iter_content(chunk_size=8192 * 1024):
                encoded_chunk = base64.b64encode(chunk).decode('utf-8')
                w.dbfs.add_block(handle, encoded_chunk)
                downloaded += len(chunk)
                if downloaded % (256 * 1024 * 1024) == 0:
                    print(f"Downloaded: {downloaded / (1024**3):.2f} GB", end='\r')
        else:
            print(f"File {url} not found. Stopping.")             
            return 
if __name__ == "__main__":
    main()