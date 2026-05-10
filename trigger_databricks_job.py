import requests
import os
import subprocess
import json

def run_workflow():
    url = os.getenv('DOWNLOAD_URL')
    host = os.getenv('DATABRICKS_HOST')
    token = os.getenv('DATABRICKS_TOKEN')
    
    parts_dir = "dbfs:/Volumes/workspace/default/tmp/parts"
    final_file = "dbfs:/Volumes/workspace/default/tmp/lichess_full.pgn.zst"
    chunk_limit = 4 * 1024 * 1024 * 1024  # 4 GB

    # 1. Czyszczenie starych śmieci
    print("🧹 Czyszczenie folderu parts w Databricks...")
    subprocess.run(["databricks", "fs", "rm", "-r", parts_dir], capture_output=True)
    subprocess.run(["databricks", "fs", "mkdirs", parts_dir], check=True)

    # 2. Pobieranie i wysyłanie paczek
    print(f"🚀 Start od zera. Pobieranie: {url}")
    try:
        with requests.get(url, stream=True, timeout=60) as r:
            r.raise_for_status()
            part = 0
            stream = r.iter_content(chunk_size=32 * 1024 * 1024) # 32 MB bufor
            
            while True:
                temp_file = f"local_part_{part}.zst"
                bytes_written = 0
                
                with open(temp_file, "wb") as f:
                    print(f"📥 Pobieranie części {part} do pamięci lokalnej...")
                    for chunk in stream:
                        f.write(chunk)
                        bytes_written += len(chunk)
                        if bytes_written >= chunk_limit:
                            break
                
                if bytes_written == 0:
                    if os.path.exists(temp_file): os.remove(temp_file)
                    break
                
                remote_path = f"{parts_dir}/part_{part:03d}.zst"
                print(f"📦 Wysyłanie części {part} do Databricks ({bytes_written // (1024*1024)} MB)...")
                
                # Wysyłka przez CLI
                subprocess.run(["databricks", "fs", "cp", temp_file, remote_path, "--overwrite"], check=True)
                
                # KLUCZ: Usuwamy plik z GHA zaraz po wysłaniu
                os.remove(temp_file)
                print(f"✅ Część {part} wysłana i usunięta z GHA.")
                part += 1

        # 3. Zlecenie łączenia plików w Databricks (Jobs API)
        print("🔗 Wszystkie części wysłane. Zlecam łączenie w jeden plik...")
        merge_on_databricks(host, token, parts_dir, final_file)

    except Exception as e:
        print(f"❌ Krytyczny błąd: {e}")
        exit(1)

def merge_on_databricks(host, token, src, dest):
    # Używamy API Jobs, żeby odpalić 'cat' na klastrze (szybkie łączenie binarne)
    # Zmień node_type_id na taki, jaki masz w Azure/AWS (np. Standard_DS3_v2)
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
                "command": f"cat /dbfs{src[5:]}/* > /dbfs{dest[5:]} && rm -rf /dbfs{src[5:]}"
            }
        }]
    }
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    requests.post(api_url, headers=headers, json=payload)
    print(f"✅ Polecenie scalenia wysłane. Sprawdź 'Runs' w panelu Databricks.")

if __name__ == "__main__":
    run_workflow()