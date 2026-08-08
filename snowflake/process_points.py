import io
import traceback
import pandas as pd
import zipfile
import logging
#from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import when_matched, when_not_matched
from snowflake.snowpark.files import SnowflakeFile
#session = get_active_session()
MONTHS = ['jan','feb','mar','apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
TEMPOS = ["rapid", "blitz", "standard"]
METADATA = "INZYNIERKA.CHECKPOINT.POINTS"
BRONZE ="@INZYNIERKA.BRONZE.POINTS"
SILVER_POINTS = 'INZYNIERKA.SILVER.POINTS'
SILVER_PLAYERS = 'INZYNIERKA.SILVER.PLAYERS'

def update_master_player_database(new_month_df,session):
    new_players = new_month_df[['ID Number', 'Name', 'Fed', 'Sex', 'Tit', 'B-day']].copy()
    new_players.columns = ['FIDE_ID', 'NAME', 'FEDERATION', 'GENDER', 'TITLE', 'BIRTH_YEAR']
    new_players = new_players.drop_duplicates(subset=['FIDE_ID'])
    snowflake_players = session.create_dataframe(new_players)
    
    try:
        target_table = session.table("INZYNIERKA.SILVER.PLAYERS")
        _ = target_table.count()
        target_table.merge(
            source = snowflake_players,
            join_expr=(target_table['FIDE_ID'] == snowflake_players['FIDE_ID']),
            clauses=[
                when_matched().update({
                    'NAME':snowflake_players['NAME'],
                    'FEDERATION':snowflake_players['FEDERATION'],
                    'GENDER':snowflake_players['GENDER'],
                    'TITLE':snowflake_players['TITLE'],
                    'BIRTH_YEAR':snowflake_players['BIRTH_YEAR']
                }),
                when_not_matched().insert({
                    'FIDE_ID': snowflake_players['FIDE_ID'],
                    'NAME': snowflake_players['NAME'],
                    'FEDERATION': snowflake_players['FEDERATION'],
                    'GENDER': snowflake_players['GENDER'],
                    'TITLE': snowflake_players['TITLE'],
                    'BIRTH_YEAR': snowflake_players['BIRTH_YEAR']
                })

            ]
        )
    except Exception as e:
        logging.error(f"Error occurred while merging player data: {e}")
        logging.error(f'Error pushing new players --> creating table and inserting data')
        snowflake_players.write.mode('append').save_as_table(SILVER_PLAYERS)
def process_twic(month,year,tempos_after_checkpoint,session):
    while True:
        logging.info(f"Processing points for Year: {year}, Month: {month}, Tempos: {tempos_after_checkpoint if tempos_after_checkpoint else TEMPOS}")
        points_df_twic=pd.DataFrame(columns = ['FIDE_ID', 'RATING', 'YEAR','MONTH', 'TEMPO'])
        points_df_twic = points_df_twic.astype({'FIDE_ID': int, 'RATING': int, 'YEAR': int, 'MONTH': int, 'TEMPO': 'category'})
        if tempos_after_checkpoint is not None:
            tmp_tempos = TEMPOS.copy()
            for tempo in tempos_after_checkpoint:
                tmp_tempos.remove(tempo)
            tempos_after_checkpoint = tmp_tempos if tmp_tempos else None
        if tempos_after_checkpoint is None:
            month +=1
            if month == 13:
                month = 1
                year +=1
        for tempo in tempos_after_checkpoint if tempos_after_checkpoint else TEMPOS:            
            month_name = MONTHS[month-1]
            file_name = f'{tempo}_{month_name}{str(year)[2:]}frl.zip'
            col_name = f"{month_name.upper()}{str(year)[2:]}"
            try:
                session.sql("BEGIN TRANSACTION").collect()
                with session.file.get_stream(f'{BRONZE}/{file_name}') as f:
                #with SnowflakeFile.open(f'{BRONZE}/{file_name}', 'rb') as f:
                    zip_content = io.BytesIO(f.read())
                    with zipfile.ZipFile(zip_content,'r') as z:
                        with z.open(z.namelist()[0]) as f2:
                            df_fide = pd.read_fwf(f2)
                            
                            update_master_player_database(df_fide,session)
                            points_df_twic= pd.DataFrame({
                            'FIDE_ID': df_fide["ID Number"],
                            'RATING': df_fide[col_name],
                            'YEAR':year,
                            'MONTH': month,
                            'TEMPO': tempo})
            
                if points_df_twic.empty:
                    logging.info(f"No data to process for Year: {year}, Month: {month}, Tempo: {tempo}. Skipping.")
                    return
                snowflake_df = session.create_dataframe(points_df_twic)
                snowflake_df.write.mode('append').save_as_table(SILVER_POINTS)
                checkpoint_df = pd.DataFrame({ 'YEAR': [year], 'MONTH': [month],'TEMPO': [tempo]})
                snowflake_checkpoint_df = session.create_dataframe(checkpoint_df)
                snowflake_checkpoint_df.write.mode('append').save_as_table(METADATA)
                session.sql("COMMIT").collect()
            except Exception as e:
                logging.error(f"Error occurred while processing file {file_name}: {e}")
                logging.info(f"File {file_name} not found in Bronze. Skipping.")
                logging.error(traceback.format_exc())
                session.sql("ROLLBACK").collect()
                return
        tempos_after_checkpoint = None
def main(session):
    session.sql(f"Create schema if not exists INZYNIERKA.SILVER").collect()
    session.sql(f"Create schema if not exists INZYNIERKA.CHECKPOINT").collect()
    try: 
        res = session.sql(f'select count(1) from {METADATA}').collect()
        if res[0][0] < 1:
            raise Exception()
        res = session.sql(f'select * from {METADATA} order by year desc, month desc limit 3').collect()
        latest_year = res[0]['YEAR']
        latest_month = res[0]['MONTH']
        tempos = []
        for row in res:
            if row['YEAR'] == latest_year and row['MONTH'] == latest_month:
                tempos.append(row['TEMPO'])
    except:

        latest_year = 2024
        latest_month = 3
        tempos = ['rapid', 'blitz', 'standard']
        session.sql(f'Create or alter table {METADATA} (YEAR int, MONTH int, TEMPO string)').collect()
    logging.info(f"Latest checkpoint - Year: {latest_year}, Month: {latest_month}, Tempos: {tempos}")

    try:
        process_twic(latest_month, latest_year, tempos, session)
    except Exception as e:
        logging.error(f"Error occurred during processing: {e}")
        return e
    return 'success'
    # df = pd.concat([df, df_to_save], ignore_index=True)
    # df.to_csv(TWIC_HISTORY_FILE, index=False)
    