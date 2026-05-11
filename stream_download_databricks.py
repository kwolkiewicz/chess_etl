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
                subprocess.run(["databricks", "fs", "cp", temp_file, remote_path, "--overwrite"], check=True)                
                os.remove(temp_file)
                part += 1


        merge_on_databricks(host, token, parts_dir, target_path)

    except Exception as e:
        exit(1)

def merge_on_databricks(host, token, src, dest):
    cluster_src = src.replace("dbfs:", "")
    cluster_dest = dest.replace("dbfs:", "")
    api_url = f"{host}/api/2.1/jobs/runs/submit"
    payload = {
        "run_name": "Merge Lichess Parts",
        "tasks": [{
            "task_key": "merge_task",
            "new_cluster": {
                "spark_version": "14.3.x-scala2.12",
                "node_type_id": "Standard_DS3_v2", 
                "num_workers": 0,
                "spark_conf": {"spark.databricks.cluster.profile": "singleNode"}
            },
            "shell_command_task": {
                "command": f"cat {cluster_src}/* > {cluster_dest} && rm -rf {cluster_src}"
            }
        }]
    }
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    response = requests.post(api_url, headers=headers, json=payload)
    run_id = response.json().get("run_id")
    status_url = f"{host}/api/2.1/jobs/runs/get?run_id={run_id}"
    while True:
        status_resp = requests.get(status_url, headers=headers)
        data = status_resp.json()
        state = data["state"]
        life_cycle = state['life_cycle_state']
        result = state['result_state']
        if life_cycle in ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"]:
            if result == "SUCCESS":
                break
            else:
                exit(1)
        time.sleep(30)
if __name__ == "__main__":
    run_workflow()