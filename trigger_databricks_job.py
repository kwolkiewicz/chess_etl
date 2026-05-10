import requests
import os
import subprocess

def upload_with_true_resume():
    url = os.getenv('DOWNLOAD_URL')
    target_dir = "dbfs:/Volumes/workspace/default/tmp/parts"
    chunk_limit = 4 * 1024 * 1024 * 1024 # 4GB

    # 1. Sprawdzamy ile części już mamy w Databricks
    part_count = 0
    try:
        res = subprocess.run(["databricks", "fs", "ls", target_dir], capture_output=True, text=True)
        if res.returncode == 0:
            # Liczymy ile plików o nazwie chess_part już tam leży
            part_count = res.stdout.count("chess_part_")
    except:
        subprocess.run(["databricks", "fs", "mkdirs", target_dir])

    # Obliczamy od którego bajtu zacząć (np. 5 części * 4GB = 20GB)
    start_byte = part_count * chunk_limit
    print(f"📦 Wykryto {part_count} części w Databricks. Wznawiam od bajtu: {start_byte}")

    # 2. Nagłówek Range - prosimy o dane od konkretnego miejsca
    headers = {"Range": f"bytes={start_byte}-"}
    
    try:
        with requests.get(url, stream=True, headers=headers, timeout=60) as r:
            # 206 to "Partial Content" - sukces wznawiania
            if r.status_code not in [200, 206]:
                print(f"❌ Serwer Lichess odrzucił żądanie: {r.status_code}")
                return

            part = part_count
            stream = r.iter_content(chunk_size=16*1024*1024) # 16MB bufor
            
            while True:
                temp_file = f"chunk_{part}.zst"
                bytes_written = 0
                
                with open(temp_file, "wb") as f:
                    print(f"📥 Pobieranie części {part}...")
                    for chunk in stream:
                        f.write(chunk)
                        bytes_written += len(chunk)
                        if bytes_written >= chunk_limit:
                            break
                
                if bytes_written == 0:
                    if os.path.exists(temp_file): os.remove(temp_file)
                    break
                
                remote_path = f"{target_dir}/chess_part_{part:03d}.zst"
                print(f"📦 Wysyłanie części {part} do Databricks...")
                subprocess.run(["databricks", "fs", "cp", temp_file, remote_path, "--overwrite"], check=True)
                os.remove(temp_file)
                print(f"✅ Część {part} wysłana pomyślnie.")
                part += 1

    except Exception as e:
        print(f"⚠️ Błąd podczas transferu: {e}")
        exit(1) # GitHub Actions spróbuje odpalić to ponownie jeśli masz retries

if __name__ == "__main__":
    upload_with_true_resume()