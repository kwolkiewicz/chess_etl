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
    
    clean_path = target_path.replace("dbfs:", "").replace("/Volumes", "")
    api_url = f"{host.rstrip('/')}/api/2.1/unity-catalog/volumes{clean_path}"

    try:
        with requests.get(url, stream=True, timeout=30) as r:
            r.raise_for_status()
            try:
                response = requests.put(
                    api_url, 
                    headers=headers, 
                    data=r.raw 
                )
                response.raise_for_status()
            except Exception as e:
                print(f"Error with uploading to databricks : {e}")
                return
            
            # downloaded = 0
            # for chunk in r.iter_content(chunk_size=1024 * 1024):
                
            #     encoded_chunk = base64.b64encode(chunk).decode('utf-8')
            #     r_add = requests.post(add_block_url, headers=headers, json={
            #         "handle": handle,
            #         "data": encoded_chunk
            #     })
            #     if r_add.status_code != 200:
            #         print(f"Error with posting to databricks : {r_add.text}")
            #         break
            #     downloaded += len(chunk)
            #     if downloaded % (256 * 1024 * 1024) == 0:
            #         print(f"Downloaded: {downloaded / (1024**3):.2f} GB", end='\r')
    except Exception as e:
        print(f"File {url} not found. Stopping.")      
    
if __name__ == "__main__":
    main()