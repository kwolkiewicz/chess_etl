import io
import pandas as pd
import re
import logging
import find_eco
#%pip install zstandard
import traceback
import zstandard as zstd
from snowflake.snowpark.files import SnowflakeFile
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
TMP_SILVER = f"{SILVER}_TMP"
BATCH_SIZE = 1_000_000

# session.use_database('INZYNIERKA')
# session.use_schema('SILVER')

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
def save_to_silver(games_list,session):
    
    if games_list:
        df_games = pd.DataFrame(games_list)
        df_games['year'] = df_games['Date'].str[:4].astype(int)
        df_games['month'] = df_games['Date'].str[5:7].astype(int)
        df_games['day'] = df_games['Date'].str[8:10].astype(int)
        #path = TMP_PATH / f'lichess_games_{file_name}.parquet'
        df_games['BlackTitle'] = df_games['BlackTitle'].fillna('NULL').astype(str)
        df_games['WhiteTitle'] = df_games['WhiteTitle'].fillna('NULL').astype(str)
        df_games_snowpark = session.create_dataframe(df_games)
    
        df_games_snowpark.write.mode('append').save_as_table(TMP_SILVER)
    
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
        session.sql(f"DROP TABLE IF EXISTS {TMP_SILVER}").collect()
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
            session.sql('Begin Transaction').collect()
            with session.file.get_stream(path) as f:
                dctx = zstd.ZstdDecompressor()
                with dctx.stream_reader(f) as reader:
                    stream = io.TextIOWrapper(reader, encoding='utf-8')
                    games_list = []
                    counter = 0
                    while True:
                        res =parse_game(stream)
                        if res is not None:
                            games_list.append(res)
                            counter += 1
                            if counter % BATCH_SIZE == 0:
                                #print(games_list)
                                logging.info(f"Saving batch of {BATCH_SIZE} games for {year}-{month_str}, counter: {counter}")
                                save_to_silver(games_list,session)
                                games_list = []
                        if res is None:
                            break

                    if games_list:
                        save_to_silver(games_list,session)
                logging.info(f'Finished transforming data for {year}-{month_str}. Total games processed: {counter}')
                try:
                    session.sql(f"DELETE FROM {SILVER} WHERE \"year\" = {year} AND \"month\" = {month}").collect() 
                except Exception as e:
                    logging.error(f"Error during delete step: {e}")
                df_to_save = session.table(TMP_SILVER)
                df_to_save.write.mode('append').save_as_table(SILVER)
                checkpoint_df = pd.DataFrame({'year': [year], 'month': [month]})
                df_snowpark_checkpoint = session.create_dataframe(checkpoint_df)
                df_snowpark_checkpoint.write.mode('append').save_as_table(CHECKPOINT)
                session.sql(f"DROP TABLE IF EXISTS {TMP_SILVER}").collect()
                session.sql('COMMIT').collect()
        except Exception as e:
            logging.error(f"{traceback.format_exc()}")
            session.sql('ROLLBACK').collect()
            break
def main(session):
    try:
        find_eco.init_eco_dict(session)
        session.sql(f"Create schema if not exists INZYNIERKA.CHECKPOINT").collect()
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