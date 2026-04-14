#parse games
import zipfile
import io
import pandas as pd
from pathlib import Path
import requests
import os
import time
from find_eco import find_eco
from dotenv import load_dotenv
import requests, json
load_dotenv()
token = os.getenv("GITHUB_TOKEN")
ALL_COLUMNS = [
    'Event', 'Site', 'Date',# 'Round',
     #'White', 'Black',
    'Result', 
    #'UTCDate', 'UTCTime', 
    'WhiteElo', 'BlackElo', #'WhiteRatingDiff', 
    #'BlackRatingDiff',
    #'ECO', 'Opening',
    #'TimeControl', 
    #'Termination', 'time_class',
    'Moves'
    ,'BlackTitle', 'WhiteTitle',
    # 'Variation'
    'WhiteFideId', 
    'BlackFideId',
    #'EventDate'
    #, 'EventType'
    # 'WhiteTeam', 'BlackTeam',
    #'CurrentPosition', 'Timezone', 'ECOUrl', 'StartTime','EndDate', 'EndTime', 'Link',
    #,'Source',
    'ECO_ID'  
]
BASE_DIR = Path(os.getcwd())
TWIC_HISTORY_FILE = BASE_DIR / "metadata" / "processed_twic.csv"
FINAL_DIR = f"/Volumes/workspace/default/data_warehouse/twic"

REMOTE_PATH = f"dbfs:/Volumes/workspace/default/tmp/tmp_file"
LOCAL_PATH = f"/Volumes/workspace/default/tmp/tmp_file"

def parse_game(stream): 
    result: dict[str, str| int | None] = {col: None for col in ALL_COLUMNS}
    num_spaces = 0
    game =''
    for line in stream:    
        key=''
        if line[0] == '[':
            for i in range(1,len(line)):
                if line[i]==' ':
                    content = line[i+1:-2]
                    content = content.strip('"')
                    if key in ALL_COLUMNS:
                        result[key] = content
                    break
                key = key + line[i]
        elif not line[0] == '\n':
            game=game + line[:-1] + ' '
        
        else:
            num_spaces = num_spaces + 1
        if num_spaces == 2:
            result['Moves'] = game
            result['ECO_ID'] = find_eco(game)     
            return result
    if result != {col: None for col in ALL_COLUMNS}:
        result['Moves'] = game
        result['ECO_ID'] = find_eco(game)
        return result
    return None

def trigger_github(url):
    github_download_url = "https://api.github.com/repos/toniejatoty/chess_etl/dispatches"
    github_action_status = "https://api.github.com/repos/toniejatoty/chess_etl/actions/runs"
    payload = {
        "event_type": "universal_import",
        "client_payload": {
            "download_url": f"{url}",
            "databricks_path": f"{REMOTE_PATH}"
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

def process_from_file_id(file_name):
    while True:
        file_name+=1 
        url = f'https://theweekinchess.com/zips/twic{file_name}g.zip'
        try:
            trigger_github(url)
        except:
            print(f"File twic{file_name}g.zip not found. Stopping.")
            return
        while not os.path.exists(LOCAL_PATH):
            parent_dir = os.path.dirname(LOCAL_PATH)
            if os.path.exists(parent_dir):
                os.listdir(parent_dir) # To jest magiczna linijka "odświeżająca"
            time.sleep(10)
        games_list = []
        with zipfile.ZipFile(LOCAL_PATH,'r') as z:
            for file in z.namelist():
                with z.open(file) as f:
                    stream = io.TextIOWrapper(f, encoding='latin-1')
                    while True:
                        res = parse_game(stream)
                        if res is not None:
                            games_list.append(res)
                        if res is None:
                            break                 
        if games_list:
            df_games = pd.DataFrame(games_list)
            df_games = df_games.rename(columns={'WhiteFideId': 'White', 'BlackFideId': 'Black'})
            df_games['year'] = df_games['Date'].str[:4].astype(int)
            df_games['month'] = df_games['Date'].str[5:7].astype(int)
            df_games['day'] = df_games['Date'].str[8:10].astype(int)
            df_games.to_parquet(
            FINAL_DIR,
            engine='pyarrow',
            index=False,
            partition_cols=['year', 'month', 'day']
            )
            
            
            checkpoint_df = pd.DataFrame({'file_name': [file_name]})
            checkpoint_df.to_csv(
                TWIC_HISTORY_FILE, 
                mode='a', 
                index=False,
                header=False 
            )
        os.remove(LOCAL_PATH)


os.makedirs(TWIC_HISTORY_FILE.parent, exist_ok=True)
if not TWIC_HISTORY_FILE.exists():
    #file_name = 1528
    file_name = 1635
    df = pd.DataFrame(columns=['file_name'])
    df.to_csv(TWIC_HISTORY_FILE, index=False)
else:
    df = pd.read_csv(TWIC_HISTORY_FILE)
    df = df.sort_values(by=['file_name'], ascending=[False])
    latest_row = df.iloc[0]
    file_name = latest_row['file_name']

process_from_file_id(file_name)