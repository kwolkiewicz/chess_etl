import base64
import requests
import os
from databricks.sdk import WorkspaceClient
def main():
    url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH")
    token = os.getenv("DATABRICKS_TOKEN")
    headers = {"Authorization": f"Bearer {token}"}
    host = os.getenv("DATABRICKS_HOST")
    temp_path = "/FileStore/lichess_import_temp.zst"

    create_url = f"{host}/api/2.0/dbfs/create"
    r_create = requests.post(create_url, headers=headers, json={"path": temp_path, "overwrite": True})
    if r_create.status_code != 200:
        print(f"Error with create request: {r_create.text}")
        return
    handle = r_create.json()['handle']
    add_block_url = f"{host}/api/2.0/dbfs/add-block"
    try:
        with requests.get(url, stream=True, timeout=30) as r:
            r.raise_for_status()
                
            downloaded = 0
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                
                encoded_chunk = base64.b64encode(chunk).decode('utf-8')
                r_add = requests.post(add_block_url, headers=headers, json={
                    "handle": handle,
                    "data": encoded_chunk
                })
                if r_add.status_code != 200:
                    print(f"Error with posting to databricks : {r_add.text}")
                    break
                downloaded += len(chunk)
                if downloaded % (256 * 1024 * 1024) == 0:
                    print(f"Downloaded: {downloaded / (1024**3):.2f} GB", end='\r')
    except Exception as e:
        print(f"File {url} not found. Stopping.")      
    finally:
        close_url = f"{host}/api/2.0/dbfs/close"
        requests.post(close_url, headers=headers, json={"handle": handle})
        print(f"Closed file handle. Total downloaded: {downloaded / (1024**3):.2f} GB")       
    w = WorkspaceClient(host=host, token=token)    
    try:
        w.dbfs.move(f"dbfs:{temp_path}", f"dbfs:{target_path}", overwrite=True)
        print("Success! File moved to Volume.")
    except Exception as e:
        print(f"Failed to move file: {e}")
if __name__ == "__main__":
    main()