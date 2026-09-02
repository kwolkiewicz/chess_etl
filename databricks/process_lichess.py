import io
import time
import pandas as pd
from pathlib import Path
import os
from find_eco import find_eco, init_eco_dict
import re
import zstandard as zstd
from download_file_using_github_action import trigger_github
from databricks.connect import DatabricksSession
from multiprocessing import Pool
spark = DatabricksSession.builder.getOrCreate()
import psutil
SHARED_ECO_DICT, SHARED_MAX_MOVES = init_eco_dict(spark)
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
    'Termination',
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
WORKSPACE_PATH = Path("/Volumes/workspace/default")

LICHESS_METADATA = WORKSPACE_PATH / "metadata" / "processed_lichess.csv"
SILVER = 'default.silver_lichess'
TMP_PATH = WORKSPACE_PATH / "tmp" / "lichess_tmp_file"
BRONZE = WORKSPACE_PATH / 'bronze' / "lichess"
BATCH_SIZE = 100_000
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.tmp")
table_schema = None



CURRENT_PROCESS = psutil.Process(os.getpid())

def get_current_metrics():
    processes = [CURRENT_PROCESS] + CURRENT_PROCESS.children(recursive=True)
    
    total_rss_bytes = 0
    for p in processes:
        try:
            total_rss_bytes += p.memory_info().rss
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
            
    total_ram_gb = total_rss_bytes / (1024 ** 3)
    cpu_usage = psutil.cpu_percent(interval=None)
    return total_ram_gb, cpu_usage
def init_worker(eco_dict, max_moves):
    import find_eco as fe
    fe.ECO_DICT = eco_dict
    fe.MAX_ECO_MOVES = max_moves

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



def save_to_silver_delta(games_list, f_out, is_first_batch=False):
    
    if games_list:
        df_games = pd.DataFrame(games_list)
        df_games['year'] = df_games['Date'].str[:4].astype(int)
        df_games['month'] = df_games['Date'].str[5:7].astype(int)
        df_games['day'] = df_games['Date'].str[8:10].astype(int)
        #path = TMP_PATH / f'lichess_games_{file_name}.parquet'
        if is_first_batch:
            global table_schema
            table_schema = spark.createDataFrame(df_games).schema
        f_out.write(df_games.to_csv(index=False, header=is_first_batch))
    
# def moves_files_from_tmp_to_final(TMP_DIR, FINAL_DIR):
#     tmp_dir = Path(TMP_DIR)
#     final_dir = Path(FINAL_DIR)

#     for item in tmp_dir.iterdir():
#         if item.is_dir():
#             target = final_dir / item.name
            
#             if target.exists():
#                 for subitem in item.iterdir():
#                     shutil.move(str(subitem), str(target / subitem.name))
#                 item.rmdir()
#             else:
#                 shutil.move(str(item), str(target))
    
def process_from_file_id(year, month):
    global spark
    while True:        
        os.makedirs(TMP_PATH, exist_ok=True)
        month+=1 
        if month > 12:
            month = 1
            year += 1
        if month <10:
            month_str = '0' + str(month)
        else:            
            month_str = str(month)
        if year == 2026 and month >=8:
            return
        if spark.catalog.tableExists(SILVER):
            spark.sql(f"DELETE FROM {SILVER} WHERE year = {year} and month = {month}")
        url = f"https://database.lichess.org/standard/lichess_db_standard_rated_{year}-{month_str}.pgn.zst"
        path = BRONZE / f"lichess_db_standard_rated_{year}-{month_str}.pgn.zst"
        if not path.exists():
            try:
                trigger_github(url, remote_path=f"dbfs:{BRONZE / f'lichess_db_standard_rated_{year}-{month_str}.pgn.zst'}", use_proxy = False, stream_download=True)
            except:
                print(f"{time.ctime(time.time())}:File lichess_db_standard_rated_{year}-{month_str}.pgn.zst not found. Stopping.")             
                return 

        with open(path, 'rb') as f:

            dctx = zstd.ZstdDecompressor()
            with dctx.stream_reader(f) as reader:
                stream = io.TextIOWrapper(reader, encoding='utf-8')
                games_list = []
                chunk = []
                counter = 0
                first_write = True
                print(f"{time.ctime(time.time())}: Started processing games for {year}-{month_str}")
                with open(TMP_PATH / f'lichess_games_{year}_{month_str}.csv', 'w') as f_out:
                    with Pool(processes=NUM_WORKERS, initializer=init_worker, initargs=(SHARED_ECO_DICT, SHARED_MAX_MOVES)) as pool:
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
                                cur_ram, cpu_usage = get_current_metrics()
                                print(f"{time.ctime(time.time())}: Saving batch of {BATCH_SIZE} games for {year}-{month_str}, counter: {counter}, resource usage: RAM: {cur_ram:.1f} GB | CPU: {cpu_usage:.1f}%")
                                save_to_silver_delta(games_list, f_out, is_first_batch= first_write)
                                first_write = False
                                games_list = []
                                chunk = []
                                try:
                                    spark.sql("SELECT 1").collect()
                                except Exception:
                                    print("Spark session was interrupted. Restarting...")   
                                    try:
                                        spark.stop()
                                    except Exception:
                                        pass
                                    spark = DatabricksSession.builder.getOrCreate()
                                if raw_lines is None:
                                    break
            spark = DatabricksSession.builder.getOrCreate()
            spark.read.format('csv').option('header', 'true').schema(table_schema).\
            load(str(TMP_PATH / f'lichess_games_{year}_{month_str}.csv')).\
            write.format('delta').mode('append').partitionBy('year', 'month', 'day').saveAsTable(SILVER)
            checkpoint_df = pd.DataFrame({'year': [year], 'month': [month]})
            stash_lichess_history_file = pd.read_csv(LICHESS_METADATA)
            checkpoint_df = pd.concat([stash_lichess_history_file,checkpoint_df], ignore_index = True)
            checkpoint_df.to_csv(
                LICHESS_METADATA, 
                index=False,
            )
            dbutils.fs.rm(str(TMP_PATH), True)
if __name__ == '__main__':
    dbutils.fs.mkdirs(str(BRONZE))
    os.makedirs(LICHESS_METADATA.parent, exist_ok=True)
    if not LICHESS_METADATA.exists() or pd.read_csv(LICHESS_METADATA).shape[0]<1:
        year = 2026
        month = 2
        df = pd.DataFrame(columns=['year', 'month'])
        df.to_csv(LICHESS_METADATA, index=False)
    else:
        df = pd.read_csv(LICHESS_METADATA)
        df = df.sort_values(by=['year', 'month'], ascending=[False, False])
        latest_row = df.iloc[0]
        year = latest_row['year']
        month = latest_row['month']

    process_from_file_id(year, month)

    #df_to_save = pd.concat([df, df_to_save], ignore_index=True)
    #df_to_save.to_csv(LICHESS_HISTORY_FILE, index=False)