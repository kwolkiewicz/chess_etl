#parse games
import zipfile
import io
import pandas as pd
from pathlib import Path
import requests
import os
from find_eco import find_eco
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
BASE_DIR = Path(__file__).resolve().parent
TWIC_HISTORY_FILE = BASE_DIR / "metadata" / "processed_twic.csv"
FINAL_DIR = BASE_DIR / "data_warehouse" / "twic"
TMP_DIR = BASE_DIR / "data_warehouse" /'tmp'/ "twic"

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
        os.makedirs(TMP_DIR, exist_ok=True)
        zip_path = TMP_DIR / f'twic{file_name}g.zip'
        headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8',
        }
        response = requests.get(url, headers=headers, timeout=15)
        
        if response.status_code == 200:
            games_list = []
            with open(zip_path, 'wb') as f:
                f.write(response.content)
            with zipfile.ZipFile(zip_path,'r') as z:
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
            os.remove(zip_path)
        else:
            print(f"File twic{file_name}g.zip not found. Stopping.")
            
            return 


os.makedirs(TWIC_HISTORY_FILE.parent, exist_ok=True)
if not TWIC_HISTORY_FILE.exists():
    #file_name = 1528
    file_name = 1635
    df = pd.DataFrame(columns=['file_name'])
else:
    df = pd.read_csv(TWIC_HISTORY_FILE)
    df = df.sort_values(by=['file_name'], ascending=[False])
    latest_row = df.iloc[0]
    file_name = latest_row['file_name']

df_to_save = process_from_file_id(file_name)
df_to_save = pd.concat([df, df_to_save], ignore_index=True)
df_to_save.to_csv(TWIC_HISTORY_FILE, index=False)