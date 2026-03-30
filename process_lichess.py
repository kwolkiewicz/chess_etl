import zstandard as zstd
import io
import pandas as pd
import re
import psutil
import gc
import os
import json
import requests
from datetime import datetime
ALL_COLUMNS = [
    'Event', 'Site', 'Date', 'Round', 'White', 'Black', 'Result', 
    'UTCDate', 'UTCTime', 'WhiteElo', 'BlackElo', #'WhiteRatingDiff', 
    #'BlackRatingDiff',
    #'ECO', 'Opening',
    'TimeControl', 'Termination', 'time_class',
    'Moves','BlackTitle', 'WhiteTitle',# 'Variation', 
    'WhiteFideId', 
    'BlackFideId', 'EventDate', 'EventType'
    # 'WhiteTeam', 'BlackTeam',
    #'CurrentPosition', 'Timezone', 'ECOUrl', 'StartTime','EndDate', 'EndTime', 'Link',
    ,'Source'  
]
METADATA_FILE = "metadata/last_id_lichess.txt"
HISTORY_FILE = "metadata/processed_history.csv"
def parse_game(stream, stream_time = None): # stream time only for chesscom because it has different format
    result = {col: None for col in ALL_COLUMNS}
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
        if not line[0] == '\n': 
            clean_moves = re.sub(r'\{.*?\}|\d+\.\.\.','',line)
            clean_moves = re.sub(r'\s+',' ', clean_moves)
            game = clean_moves

        else:
            num_spaces = num_spaces + 1
        if num_spaces == 2:
            result['Moves'] = game
            result['Source'] = 'lichess'
            if stream_time is not None:
                result['time_class'] = next(stream_time)
            return result
    if result != {col: None for col in ALL_COLUMNS}:
        result['Moves'] = game
        result['Source'] = 'lichess'
        if stream_time is not None:
                result['time_class'] = next(stream_time)         
        return result
    return None
def find_my_eco(move_list, max_moves,eco_dict):
    for i in range(min(max_moves-1, len(move_list)), 0, -1):
        current_sequence = " ".join(move_list[:i])
        
        if current_sequence in eco_dict:
            return eco_dict[current_sequence]
            
    return "No opening found"
def create_moves_dim(df):
    if os.path.exists(METADATA_FILE):
        with open(METADATA_FILE, 'r') as f:
            lst_id = json.load(f).get('last_id', 0)
    else:
        lst_id = 0
    moves_dim = pd.DataFrame({
        'id' : range(lst_id, lst_id + len(df)),
        'Moves': df.pop('Moves'),
        'Result': df.pop('Result'),
        'Date': df['Date'] 
    })
    df['id_moves'] = moves_dim['id']
    with open(METADATA_FILE, 'w') as f:
        json.dump({'last_id': lst_id + len(df)}, f)
    return moves_dim
def save_to_parquet(games_list, max_moves, eco_dict):
    df_chunk = pd.DataFrame(games_list)
    df_chunk['clean_moves'] = (
    df_chunk['Moves']
    .str.replace(r'\d+\.+\s*', '', regex=True)        # Usuwa "1. ", "2. " itd.
    .str.replace(r'\s*(1-0|0-1|1/2-1/2)\s*$', '', regex=True) # Usuwa wynik z końca
    .str.split() # Dzieli na listę: ['e4', 'c6', 'd4', ...]
)
    df_chunk['eco_code'] = df_chunk['clean_moves'].map(lambda x: find_my_eco(x, max_moves, eco_dict))
    moves_dim = create_moves_dim(df_chunk)
    df_chunk['Date'] = pd.to_datetime(df_chunk['Date'])
    moves_dim['Date'] = pd.to_datetime(moves_dim['Date'])
    output_dir = "data_warehouse"
    facts_dir = os.path.join(output_dir, 'facts')
    moves_dir = os.path.join(output_dir, 'moves')
    os.makedirs(output_dir, exist_ok=True)

    #players.to_parquet("data_warehouse/players.parquet")
    # points_df.assign(year = points_df.Date.dt.year, month = points_df.Date.dt.month).to_parquet(
    #     "data_warehouse/points.parquet",
    #     engine='pyarrow',
    #     index=False,
    #     partition_cols = ['year', 'month'])
    df_chunk.assign(year = df_chunk.Date.dt.year, month = df_chunk.Date.dt.month, day = df_chunk.Date.dt.day).to_parquet(
        facts_dir, 
        engine='pyarrow', 
        index=False,
        partition_cols=['year', 'month', 'day'] 
    )
    moves_dim.assign(year = moves_dim.Date.dt.year, month = moves_dim.Date.dt.month, day = moves_dim.Date.dt.day).to_parquet(
        moves_dir, 
        engine='pyarrow', 
        index=False,
        partition_cols=['year', 'month', 'day'] 
    )
def download_and_process(url):
    response = requests.get(url, stream=True)
    local_path =r"lichess_games.pgn.zst"
    with open(local_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=1024*1024):
            if chunk:
                f.write(chunk)
    games_list=[]
    total_processed = 0
    df_eco = pd.read_parquet("data_warehouse/chess_openings.parquet")
    eco_dict = dict(zip(df_eco['pgn_clean'], df_eco.index))
    max_moves = df_eco['pgn_clean'].str.split().str.len().max()
    del df_eco
    gc.collect()

    with open(local_path,'rb') as f:
        dctx = zstd.ZstdDecompressor()
        with dctx.stream_reader(f) as reader:
            stream = io.TextIOWrapper(reader, encoding='utf-8')
            while True:
                res = parse_game(stream)
                if res is not None:
                    games_list.append(res)
                    total_processed += 1
                    if psutil.virtual_memory().percent >80:
                        save_to_parquet(games_list,max_moves, eco_dict)
                        games_list=[]
                if res is None:
                    if games_list:
                        save_to_parquet(games_list, max_moves, eco_dict)                    
                    break       
    
    os.remove(local_path)

df_history = pd.read_csv(HISTORY_FILE)
latest_file = df_history['file_name'].max()
base_url = "https://database.lichess.org/standard/lichess_db_standard_rated_"
match = re.search(r'(\d{4})-(\d{2})', latest_file)
year = int(match.group(1))
month = int(match.group(2))
new_files = []
while True:
        month += 1
        if month > 12:
            month = 1
            year += 1
            
        file_name = f"lichess_db_standard_rated_{year}-{month:02d}.pgn.zst"
        url = f"{base_url}{year}-{month:02d}.pgn.zst"

        response = requests.head(url, timeout=5)
        if response.status_code == 200:
            print(f"✅ [DOSTĘPNY] {file_name}")
            new_files.append({"file_name": file_name, "url": url})
        else:
            break 
for new_file in new_files:
    download_and_process(new_file['url'])
    new_entry = {
        'timestamp': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        'file_name': new_file['file_name'],
    }
    df_history = pd.concat([df_history, pd.DataFrame([new_entry])], ignore_index=True)
    df_history.to_csv(HISTORY_FILE, index=False)