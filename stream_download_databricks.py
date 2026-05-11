import time
import requests
import os
import subprocess
def run_workflow():
    url = os.getenv('DOWNLOAD_URL')
    host = os.getenv('DATABRICKS_HOST')
    token = os.getenv('DATABRICKS_TOKEN')
    target_path = os.getenv('TARGET_PATH')
    dir_path = os.path.dirname(target_path)
    parts_dir = dir_path + "/parts"
    chunk_limit = 4 * 1024 * 1024 * 1024  # 4 GB
    try:

        part = 0
        subprocess.run(["databricks", "fs", "mkdirs", parts_dir])
        while True:
            start_byte = part * chunk_limit
            headers = {"Range": f"bytes={start_byte}-{start_byte + chunk_limit - 1}"}
            temp_file = f"local_part_{part}.zst"
            bytes_written = 0
            with requests.get(url, stream=True, timeout=60, headers=headers) as r:
                if r.status_code == 416:
                    print(f"End of file")
                    break
                r.raise_for_status()
                
                stream = r.iter_content(chunk_size=32 * 1024 * 1024)
                with open(temp_file, "wb") as f:
                    for chunk in stream:
                        f.write(chunk)
                        bytes_written += len(chunk)
                        if bytes_written >= chunk_limit:
                            break
                if bytes_written ==0:
                    os.remove(temp_file)
                    break
                remote_path = f"{parts_dir}/part_{part}.zst"
                max_retries = 3
                success=False
                for attempt in range(max_retries):
                    try:
                        subprocess.run(["databricks", "fs", "cp", temp_file, remote_path, "--overwrite"], check=True) 
                        success = True
                        break               
                    except: 
                        time.sleep(20)
                if not success:
                    print('failed to upload part to databricks')
                    exit(2)
                os.remove(temp_file)
                part += 1

    except Exception as e:
        exit(1)

if __name__ == "__main__":
    run_workflow()