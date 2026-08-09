#parse games
import logging
import zipfile
import io
import pandas as pd
from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.files import SnowflakeFile
import find_eco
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
SILVER = 'INZYNIERKA.SILVER.TWIC'
BRONZE = '@INZYNIERKA.BRONZE.TWIC'
CHECKPOINT ='INZYNIERKA.CHECKPOINT.TWIC'

#session = get_active_session()
#session.use_database('INZYNIERKA')
#session.use_schema('SILVER')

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
            result['ECO_ID'] = find_eco.find_eco(game)     
            return result
    if result != {col: None for col in ALL_COLUMNS}:
        result['Moves'] = game
        result['ECO_ID'] = find_eco.find_eco(game)
        return result
    return None
def process_from_file_id(file_name,session):
    while True:
        session.sql("BEGIN TRANSACTION").collect()
        file_name+=1 
        file_path = f'{BRONZE}/{file_name}.zip'
        games_list = []
        logging.info(f"Processing file {file_name}...")
        try:        
            with session.file.get_stream(file_path) as f:
            #with SnowflakeFile.open(file_path, 'rb') as f:
                zip_content = io.BytesIO(f.read())
                with zipfile.ZipFile(zip_content,'r') as z:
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
                df_snowpark = session.create_dataframe(df_games)
                df_snowpark.write.mode('append').save_as_table(SILVER)
                checkpoint_df = pd.DataFrame({'file_name': [file_name]})
                df_snowpark_checkpoint = session.create_dataframe(checkpoint_df)
                df_snowpark_checkpoint.write.mode('append').save_as_table(CHECKPOINT)
        except Exception as e:
            session.sql("ROLLBACK").collect()
            logging.error(f"Error processing file {file_name}: {e}")
            logging.error(f"Error: {e}")
            return 
        session.sql("COMMIT").collect()
def main(session):
    try:
        session.sql(f"Create schema if not exists INZYNIERKA.CHECKPOINT").collect()
        res = session.sql(f'select count(1) from {CHECKPOINT}').collect()
        if res[0][0] == 0:
            raise Exception
        file_name = session.sql(f'select "file_name" from {CHECKPOINT} order by file_name desc limit 1').collect()
        
    except:
        #file_name = 1528
        file_name = 1635

        session.sql(f'Create or alter table {CHECKPOINT} (file_name int)').collect()
    try:
        find_eco.init_eco_dict(session)
        process_from_file_id(file_name, session)
        
    except Exception as e:
        logging.error(f"Error occurred: {e}")
        
    
