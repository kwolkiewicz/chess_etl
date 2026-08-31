import io
import shutil
import pandas as pd
from pathlib import Path
import psutil
import requests
import os
from find_eco import find_eco
import re
import zstandard as zstd
import time
import pyarrow as pa
import pyarrow.parquet as pq
from multiprocessing import Pool
NUM_WORKERS = 4
ALL_COLUMNS = [
    'Event', 'Site', 'Date',# 'Round',
    'White', 'Black', 
    'Result', 
    'UTCDate', 'UTCTime', 
    'WhiteElo', 'BlackElo', #'WhiteRatingDiff', 
    #'BlackRatingDiff',
    #'ECO', 'Opening',
    'TimeControl', 
    'Termination'
    #, 'time_class',
    'Moves'
    ,'BlackTitle', 'WhiteTitle' ,
    # 'Variation'
    #'WhiteFideId', 
    #'BlackFideId',
    #'EventDate'
    #, 'EventType'
    # 'WhiteTeam', 'BlackTeam',
    #'CurrentPosition', 'Timezone', 'ECOUrl', 'StartTime','EndDate', 'EndTime', 'Link',
    #,'Source',
    'ECO_ID'  
]
BASE_DIR = Path(__file__).resolve().parent
LICHESS_HISTORY_FILE = BASE_DIR / "metadata" / "processed_lichess.csv"
#TMP_DIR = Path(r"E:\tmp") #BASE_DIR / "tmp"
TMP_DIR = Path(BASE_DIR / "tmp") #BASE_DIR / "tmp"
#FINAL_DIR = Path(r"E:\Nowy folder") #BASE_DIR / "data_warehouse" / "lichess"
FINAL_DIR = Path(BASE_DIR / "data_warehouse" / "lichess") #BASE_DIR / "data_warehouse" / "lichess"
TMP_FILE = TMP_DIR / "lichess_temp.pgn.zst"
BATCH_SIZE = 100_000
CURRENT_PROCESS = psutil.Process(os.getpid())

def get_current_metrics():
    mem_info = CURRENT_PROCESS.memory_info()
    current_ram_mb = mem_info.rss /1024/ 1024/1024
    peak_ram_mb = getattr(mem_info, 'peak_wset', mem_info.rss) /1024/ 1024/1024
    cpu_usage = psutil.cpu_percent(interval=None)
    return current_ram_mb, peak_ram_mb, cpu_usage

def parse_games(lines_list): 
    result: dict[str, str| int | None] = {col: None for col in ALL_COLUMNS}
    num_spaces = 0
    game =''
    for line in lines_list:    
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
            clean_moves = re.sub(r'\{.*?\}|\d+\.\.\.','',line)
            clean_moves = re.sub(r'\s+',' ', clean_moves)
            game = clean_moves
        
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




def parse_games_chunk(chunk):
    result_list = []
    
    for raw_game in chunk:
        res = parse_games(raw_game)
        
        if res is not None:
            result_list.append(res)
            
    return result_list

def read_raw_game(stream):
    lines = []
    num_spaces = 0
    for line in stream:
        lines.append(line)
        if line == '\n':
            num_spaces += 1
            if num_spaces == 2:
                return lines
    if lines == []:
        return None
    return lines

def save_to_parquet(games_list, output_dir, writers):
    if games_list:
        df_games = pd.DataFrame(games_list)
        df_games['year'] = df_games['Date'].str[:4].astype(int)
        df_games['month'] = df_games['Date'].str[5:7].astype(int)
        df_games['day'] = df_games['Date'].str[8:10].astype(int)
        for day, group in df_games.groupby('day'):
            if day not in writers:
                day_dir = Path(output_dir) / f"year={group['year'].iloc[0]}" / f"month={group['month'].iloc[0]}" / f"day={day}"
                day_dir.mkdir(parents=True, exist_ok=True)
                file_path = day_dir / "data.parquet"
                
                clean_df = group.drop(columns=['day', 'month', 'year'])
                table = pa.Table.from_pandas(clean_df, preserve_index=False)
                writer = pq.ParquetWriter(file_path, table.schema)
                writer.write_table(table)
                writers[day] = writer
            else:
                clean_df = group.drop(columns=['day', 'month', 'year'])
                table = pa.Table.from_pandas(clean_df, preserve_index=False)
                writers[day].write_table(table)
            
    return writers
def moves_files_from_tmp_to_final(TMP_DIR, FINAL_DIR):
    tmp_dir = Path(TMP_DIR)
    final_dir = Path(FINAL_DIR)

    for item in tmp_dir.iterdir():
        if item.is_dir():
            target = final_dir / item.name
            
            if target.exists():
                for subitem in item.iterdir():
                    shutil.move(str(subitem), str(target / subitem.name))
                item.rmdir()
            else:
                shutil.move(str(item), str(target))
    
def process_from_file_id(year, month):
    while True:
        month+=1 
        if month > 12:
            month = 1
            year += 1
        if month <10:
            month_str = '0' + str(month)
        else:            
            month_str = str(month)
        url = f"https://database.lichess.org/standard/lichess_db_standard_rated_{year}-{month_str}.pgn.zst"
        os.makedirs(FINAL_DIR, exist_ok=True)
        os.makedirs(TMP_DIR, exist_ok=True)
        with requests.get(url, stream=True, timeout=30) as r:
            if r.status_code == 200:
                with open(TMP_FILE, 'wb') as f:
                    downloaded = 0
                    for chunk in r.iter_content(chunk_size=8192 * 1024):
                        f.write(chunk)
                        downloaded += len(chunk)
                        print(f"{time.ctime(time.time())}Downloaded: {downloaded / (1024**3):.2f} GB", end='\r')
            else:
                print(f"{time.ctime(time.time())}: File lichess_db_standard_rated_{year}-{month_str}.pgn.zst not found. Stopping.")             
                return 
        writers = {}
        games_list = []
        chunk = []
        with open(TMP_FILE, 'rb') as f:

            dctx = zstd.ZstdDecompressor()
            with dctx.stream_reader(f) as reader:
                stream = io.TextIOWrapper(reader, encoding='utf-8')
                
                counter = 0
                print(f"{time.ctime(time.time())}: Started processing games for {year}-{month_str}")
                with Pool(processes=NUM_WORKERS) as pool:
                    
                    while True:
                        raw_lines = read_raw_game(stream)
                        if raw_lines is not None:
                            chunk.append(raw_lines)
                        if raw_lines is None or len(chunk) == BATCH_SIZE:
                            if len(chunk) == 0:
                                break
                            sub_size = max(1, len(chunk) // NUM_WORKERS)
                            sub_chunks = [chunk[i:i + sub_size] for i in range(0, len(chunk), sub_size)]
                            results = pool.map(parse_games_chunk, sub_chunks)
                            for parsed_list in results:
                                games_list.extend(parsed_list)
                            counter += len(games_list)
                            cur_ram, peak_ram, cpu_usage = get_current_metrics()
                            print(f"{time.ctime(time.time())}: Saving batch of {BATCH_SIZE} games for {year}-{month_str}, counter: {counter}, resource usage: RAM: {cur_ram:.1f} GB | Peak RAM: {peak_ram:.1f} GB | CPU: {cpu_usage:.1f}%")
                            writers = save_to_parquet(games_list, TMP_DIR, writers)
                            games_list = []
                            chunk = []
                            if raw_lines is None:
                                break

            for w in writers.values():
                w.close()
            moves_files_from_tmp_to_final(TMP_DIR, FINAL_DIR)
            checkpoint_df = pd.DataFrame({'year': [year], 'month': [month]})
            checkpoint_df.to_csv(
                LICHESS_HISTORY_FILE, 
                mode='a', 
                index=False,
                header=False 
            )
            os.remove(TMP_FILE)
if __name__ == '__main__':
        
    os.makedirs(LICHESS_HISTORY_FILE.parent, exist_ok=True)
    if not LICHESS_HISTORY_FILE.exists():
        year = 2026
        month = 2
        df = pd.DataFrame(columns=['year', 'month'])
        df.to_csv(LICHESS_HISTORY_FILE, index=False)
    else:
        df = pd.read_csv(LICHESS_HISTORY_FILE)
        if df.empty:
            year = 2026
            month = 2
        else:
            df = df.sort_values(by=['year', 'month'], ascending=[False, False])
            latest_row = df.iloc[0]
            year = latest_row['year']
            month = latest_row['month']

    process_from_file_id(year, month)

    #df_to_save = pd.concat([df, df_to_save], ignore_index=True)
    #df_to_save.to_csv(LICHESS_HISTORY_FILE, index=False)