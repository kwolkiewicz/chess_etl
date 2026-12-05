import gc
import io
import os
import pandas as pd
import re
import logging
import find_eco
import time
#%pip install zstandard
import traceback
import zstandard as zstd
from multiprocessing import Pool
import psutil

CURRENT_PROCESS = psutil.Process(os.getpid())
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
SILVER = 'INZYNIERKA.SILVER.LICHESS'
BRONZE = '@INZYNIERKA.BRONZE.LICHESS'
CHECKPOINT ='INZYNIERKA.CHECKPOINT.LICHESS'
#TMP_SILVER = f"{SILVER}_TMP"
BATCH_SIZE = 100_000
STAGE_TEMP = '@INZYNIERKA.TEMP.LICHESS_STAGE'

# session.use_database('INZYNIERKA')
# session.use_schema('SILVER')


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
            result['ECO_ID'] = find_eco.find_eco(game)     
            return result
    if result != {col: None for col in ALL_COLUMNS}:
        result['Moves'] = game
        result['ECO_ID'] = find_eco.find_eco(game)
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
def save_to_silver(session):
    session.sql(f"""
                    COPY INTO {SILVER}
                    FROM {STAGE_TEMP}/
                    FILE_FORMAT = (TYPE = PARQUET)
                    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                    PURGE = TRUE;
                """).collect()
def save_to_tmp(games_list,session,batch_idx):
    
    if games_list:
        df_games = pd.DataFrame(games_list)
        df_games['year'] = df_games['Date'].str[:4].astype(int)
        df_games['month'] = df_games['Date'].str[5:7].astype(int)
        df_games['day'] = df_games['Date'].str[8:10].astype(int)
        
        df_games['BlackTitle'] = df_games['BlackTitle'].fillna('NULL').astype(str)
        df_games['WhiteTitle'] = df_games['WhiteTitle'].fillna('NULL').astype(str)
        path = f'/tmp/lichess_games_{batch_idx}.parquet'
        
        #df_games_snowpark = session.create_dataframe(df_games)
        df_games.to_parquet(path)
        session.file.put(path, f"{STAGE_TEMP}/",overwrite=True, auto_compress=False)
        os.remove(path)
        if batch_idx <=BATCH_SIZE:
            empty_snowpark_df = session.create_dataframe(df_games.head(0))
            empty_snowpark_df.write.mode('append').save_as_table(SILVER)
        del df_games
        gc.collect()
#        df_games_snowpark.write.mode('append').save_as_table(SILVER)
    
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
    
def process_from_file_id(year, month, session):
    while True:        
        #session.sql(f"DROP TABLE IF EXISTS {TMP_SILVER}").collect()
        month+=1 
        if month > 12:
            month = 1
            year += 1
        if month <10:
            month_str = '0' + str(month)
        else:            
            month_str = str(month)
        logging.info(f"Processing file for Year: {year}, Month: {month}...")
        
        path = f"{BRONZE}/lichess_db_standard_rated_{year}-{month_str}.pgn.zst"
        try:
            files_list = session.sql(f"list {path}").collect()
            if len(files_list) == 0:
                logging.warning(f'File for Year: {year}, Month: {month} not found. Stopping.')
                break
        except:
            logging.warning(f'File for Year: {year}, Month: {month} not found. Stopping.')
            break
        try:
            try:
                session.sql(f"DELETE FROM {SILVER} WHERE \"year\" = {year} AND \"month\" = {month}").collect() 
            except Exception as e:
                logging.error(f"Error during delete step: {e}")
            try:
                session.sql(f"REMOVE {STAGE_TEMP}/").collect()
            except Exception as e:
                logging.error(f"Error during remove step: {e}")
            with session.file.get_stream(path) as f:
                dctx = zstd.ZstdDecompressor()
                with dctx.stream_reader(f) as reader:
                    stream = io.TextIOWrapper(reader, encoding='utf-8')
                    games_list = []
                    chunk = []
                    counter = 0
                    #with ProcessPoolExecutor(max_workers=NUM_WORKERS) as pool:
                    with Pool(processes=NUM_WORKERS, maxtasksperchild=5) as pool:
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
                                logging.info(f"{time.ctime(time.time())}: Saving batch of {len(chunk)} games for {year}-{month_str}, counter: {counter}, resource usage: RAM: {cur_ram:.1f} GB | CPU: {cpu_usage:.1f}%")
                                save_to_tmp(games_list,session, counter)
                                games_list = []
                                chunk = []
                                if raw_lines is None:
                                    break
                logging.info(f'{time.ctime(time.time())}:Finished transforming data for {year}-{month_str}. Total games processed: {counter}')
                save_to_silver(session)
                #df_to_save = session.table(TMP_SILVER)
                #df_to_save.write.mode('append').save_as_table(SILVER)
                checkpoint_df = pd.DataFrame({'year': [year], 'month': [month]})
                df_snowpark_checkpoint = session.create_dataframe(checkpoint_df)
                df_snowpark_checkpoint.write.mode('append').save_as_table(CHECKPOINT)
                #session.sql(f"DROP TABLE IF EXISTS {TMP_SILVER}").collect()
                
        except Exception as e:
            logging.error(f"{traceback.format_exc()}")
            try:
                session.sql(f"DELETE FROM {SILVER} WHERE \"year\" = {year} AND \"month\" = {month}").collect() 
            except Exception as e:
                logging.error(f"Error during cleanup step: {e}")
            break
def main(session):
    try:
        
        find_eco.init_eco_dict(session)
        session.sql(f"Create schema if not exists INZYNIERKA.CHECKPOINT").collect()

        stage_name = STAGE_TEMP.lstrip('@')
        schema_name = stage_name.rsplit('.', 1)[0]
        
        session.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}").collect()
        session.sql(f"CREATE STAGE IF NOT EXISTS {stage_name}").collect()

        res = session.sql(f'select count(1) from {CHECKPOINT}').collect()
        if res[0][0]<1:
            raise Exception()
        res = session.sql(f"select * from {CHECKPOINT} order by year desc, month desc limit 3").collect()
        latest_row = res[0]
        year = latest_row['year']
        month = latest_row['month']
    except:
        year = 2026
        month = 2
        session.sql(f'Create or alter table {CHECKPOINT} (year int, month int)').collect()

    process_from_file_id(year, month, session)

    #df_to_save = pd.concat([df, df_to_save], ignore_index=True)
    #df_to_save.to_csv(LICHESS_HISTORY_FILE, index=False)