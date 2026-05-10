import requests
import os
import json
import subprocess

def run():
    url = os.getenv('DOWNLOAD_URL')
    host = os.getenv('DATABRICKS_HOST')
    token = os.getenv('DATABRICKS_TOKEN')
    
    parts_dir = "dbfs:/Volumes/workspace/default/tmp/parts"
    final_file = "dbfs:/Volumes/workspace/default/tmp/lichess_2021_01_full.pgn.zst"
    chunk_limit = 4 * 1024 * 1024 * 1024 # 4GB

    # 1. Czyszczenie i przygotowanie
    print("🧹 Czyszczenie starych części na Databricks...")
    subprocess.run(["databricks", "fs", "rm", "-r", parts_dir], capture_output=True)
    subprocess.run(["databricks", "fs", "mkdirs", parts_dir], check=True)

    # 2. Pobieranie strumieniowe w kawałkach
    print(f"🚀 Pobieranie z: {url}")
    with requests.get(url, stream=True, timeout=60) as r:
        r.raise_for_status()
        part = 0
        stream = r.iter_content(chunk_size=32*1024*1024) # 32MB bufor
        
        while True:
            temp_file = f"local_part_{part}.zst"
            bytes_written = 0
            with open(temp_file, "wb") as f:
                for chunk in stream:
                    f.write(chunk)
                    bytes_written += len(chunk)
                    if bytes_written >= chunk_limit:
                        break
            
            if bytes_written == 0:
                if os.path.exists(temp_file): os.remove(temp_file)
                break
            
            print(f"📦 Wysyłanie części {part} ({bytes_written // (1024*1024)} MB)...")
            remote_path = f"{parts_dir}/part_{part:03d}.zst"
            subprocess.run(["databricks", "fs", "cp", temp_file, remote_path, "--overwrite"], check=True)
            os.remove(temp_file) # Czyścimy dysk GHA natychmiast
            part += 1

    # 3. ŁĄCZENIE (Finał)
    # Wysyłamy żądanie do API Databricks, żeby skleiło pliki komendą powłoki
    print("🔗 Łączenie części w jeden plik na Databricks...")
    merge_parts_on_databricks(host, token, parts_dir, final_file)

def merge_parts_on_databricks(host, token, src, dest):
    # Wykorzystujemy 'Runs Submit', żeby odpalić szybką komendę 'cat' na klastrze
    # Musisz mieć zdefiniowany node_type_id zgodny z Twoim Azure/AWS (np. Standard_DS3_v2)
    api_url = f"{host}/api/2.1/jobs/runs/submit"
    payload = {
        "run_name": "Merge Chess Parts",
        "tasks": [{
            "task_key": "merge_step",
            "new_cluster": {
                "spark_version": "14.3.x-scala2.12",
                "node_type_id": "Standard_DS3_v2", 
                "num_workers": 0,
                "spark_conf": {"spark.databricks.cluster.profile": "singleNode"}
            },
            "shell_command_task": {
                "command": f"cat /dbfs{src[5:]}/* > /dbfs{dest[5:]} && rm -rf /dbfs{src[5:]}"
            }
        }]
    }
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    resp = requests.post(api_url, headers=headers, json=payload)
    if resp.status_code == 200:
        print(f"✅ Zlecono łączenie plików. Run ID: {resp.json()['run_id']}")
    else:
        print(f"❌ Nie udało się zlecić łączenia: {resp.text}")

if __name__ == "__main__":
    run()