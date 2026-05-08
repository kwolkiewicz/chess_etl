import os
import time
from dotenv import load_dotenv
import requests, json
load_dotenv()
token = os.getenv("GITHUB_TOKEN")
REMOTE_PATH = f"dbfs:/Volumes/workspace/default/tmp/tmp_file"
def trigger_github(url):
    github_download_url = "https://api.github.com/repos/toniejatoty/chess_etl/dispatches"
    github_action_status = "https://api.github.com/repos/toniejatoty/chess_etl/actions/runs"
    proxy_url="socks5h://164.92.179.1:1083"
    payload = {
        "event_type": "universal_import",
        "client_payload": {
            "download_url": f"{url}",
            "databricks_path": f"{REMOTE_PATH}",
            "proxy": f"{proxy_url}"
        }
    }
    header = {"Authorization": f"Bearer {token}"}
    response = requests.post(github_download_url, headers=header, data=json.dumps(payload))
    response.raise_for_status()
    time.sleep(10)
    while True:
        resp = requests.get(github_action_status, headers=header)
        resp.raise_for_status()
        latest_run = resp.json()['workflow_runs'][0]
        status = latest_run['status']
        
        if status == 'completed':
            conclusion = latest_run['conclusion']
            if conclusion == 'success':
                break
            else:
                raise Exception('Github action failed')    
        time.sleep(10)