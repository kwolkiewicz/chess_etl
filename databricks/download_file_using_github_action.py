import os
import time
from dotenv import find_dotenv, load_dotenv
from databricks.sdk.runtime import dbutils
import requests, json
load_dotenv(find_dotenv())
token = dbutils.secrets.get(scope="lichess_scope", key="GITHUB_TOKEN")
#token = os.getenv("TOKEN")
def trigger_github(url, remote_path, use_proxy = True, stream_download=False ):
    github_download_url = "https://api.github.com/repos/kwolkiewicz/chess_etl/dispatches"
    github_action_status = "https://api.github.com/repos/kwolkiewicz/chess_etl/actions/runs"

    #https://dashboard.webshare.io/13338993/proxy/list?authenticationMethod=%22username_password%22&connectionMethod=%22direct%22&proxyControl=%220%22&rowsPerPage=10&page=0&order=%22asc%22&orderBy=null&searchValue=%22%22&removeType=%22refresh_all%22
    proxy_url=os.getenv('PROXY_URL') if use_proxy else ''
    
    event_type = "universal_import" if not stream_download else "stream_import"
    payload = {
        "event_type": event_type,
        "client_payload": {
            "download_url": f"{url}",
            "databricks_path": f"{remote_path}",
            "proxy": proxy_url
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
                if stream_download:
                    clean_remote_path = remote_path.replace("dbfs:", "")
                    parts_path = "/Volumes/workspace/default/bronze/lichess/parts"
                    os.system(f"cat {parts_path}/* > {clean_remote_path}")
    
                    os.system(f"rm -rf {parts_path}")
                    break
                break
            else:
                raise Exception('Github action failed')    
        time.sleep(10)

