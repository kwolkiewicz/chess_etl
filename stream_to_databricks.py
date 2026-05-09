import base64
import requests
import os
def main():
    url = os.getenv("DOWNLOAD_URL")
    target_path = os.getenv("DATABRICKS_PATH")
    token = os.getenv("DATABRICKS_TOKEN")
    headers = {"Authorization": f"Bearer {token}"}
    host = os.getenv("DATABRICKS_HOST")
    api_url = f"{host}/api/2.1/unity-catalog/volumes{target_path}"

    with requests.get(url, stream=True, timeout=30) as r:
        if r.status_code == 200:
            response = requests.put(
            api_url,
            headers=headers,
            data=r.iter_content(chunk_size=10 * 1024 * 1024) # 10MB chunk-size
            )
            if response.status_code == 200:
                print(f"File successfully uploaded to Databricks at {target_path}")

            else:
                print(f"Failed to upload file to Databricks. Status code: {response.status_code}, Response: {response.text}")
            # downloaded = 0
            # for chunk in r.iter_content(chunk_size=1024 * 1024):
            #     encoded_chunk = base64.b64encode(chunk).decode('utf-8')
            #     downloaded += len(chunk)
            #     if downloaded % (256 * 1024 * 1024) == 0:
            #         print(f"Downloaded: {downloaded / (1024**3):.2f} GB", end='\r')
        else:
            print(f"File {url} not found. Stopping.")             
            return 
if __name__ == "__main__":
    main()