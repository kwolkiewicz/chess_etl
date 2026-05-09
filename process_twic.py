#parse games
import zipfile
import io
import pandas as pd
from pathlib import Path
import os
import time
from find_eco import find_eco
from download_file_using_github_action import trigger_github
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
WORKSPACE_PATH = Path("/Volumes/workspace/default")
TWIC_HISTORY_FILE = WORKSPACE_PATH / "metadata" / "processed_twic.csv"

FINAL_DIR = WORKSPACE_PATH / "data_warehouse" / "twic"

LOCAL_PATH = WORKSPACE_PATH / "tmp" / "tmp_file"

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
                os.listdir(parent_dir) 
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
            stash_twic_history_file = pd.read_csv(TWIC_HISTORY_FILE)
            checkpoint_df = pd.concat([stash_twic_history_file,checkpoint_df], ignore_index = True)
            checkpoint_df.to_csv(
                TWIC_HISTORY_FILE, 
                index=False,
            )
        os.remove(LOCAL_PATH)


os.makedirs(TWIC_HISTORY_FILE.parent, exist_ok=True)
if not TWIC_HISTORY_FILE.exists() or pd.read_csv(TWIC_HISTORY_FILE).shape[0]<=1:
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