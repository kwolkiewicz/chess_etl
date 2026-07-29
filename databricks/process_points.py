import os
from pathlib import Path
import pandas as pd
import zipfile
from pathlib import Path
from download_file_using_github_action import trigger_github
MONTHS = ['jan','feb','mar','apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
TEMPOS = ["rapid", "blitz", "standard"]
WORKSPACE_PATH = Path("/Volumes/workspace/default")
LOCAL_PATH = WORKSPACE_PATH / "tmp" / "tmp_file"
METADATA = WORKSPACE_PATH / "metadata" / "processed_points.csv"
BRONZE = WORKSPACE_PATH / 'bronze' / "points"
SILVER_POINTS = 'default.silver_points'
SILVER_PLAYERS = 'default.silver_players'
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.metadata")
def update_master_player_database(new_month_df):
    new_players = new_month_df[['ID Number', 'Name', 'Fed', 'Sex', 'Tit', 'B-day']].copy()
    new_players.columns = ['fide_id', 'name', 'federation', 'gender', 'title', 'birth_year']
    
    new_players = new_players.drop_duplicates(subset=['fide_id'])
    spark_players = spark.createDataFrame(new_players)
    if not spark.catalog.tableExists(SILVER_PLAYERS):
        spark_players.write.format('delta').mode('append').saveAsTable(SILVER_PLAYERS)
        return
    spark_players.createOrReplaceTempView('updates')
    spark.sql(f"""MERGE INTO {SILVER_PLAYERS} as target 
                using updates as source
                on target.fide_id = source.fide_id
              when matched then
              update set
              target.name = source.name,
              target.federation = source.federation,
              target.gender = source.gender,
              target.title = source.title,
              target.birth_year = source.birth_year
              when not matched then
              insert (fide_id, name, federation, gender, title, birth_year)
              values (source.fide_id, source.name, source.federation, source.gender, source.title, source.birth_year)
              """ )
    return 
def download_twic_points(month,year,tempos_after_checkpoint):
    while True:
        print(f"Processing points for Year: {year}, Month: {month}, Tempos: {tempos_after_checkpoint if tempos_after_checkpoint else TEMPOS}")
        points_df_twic=pd.DataFrame(columns = ['fide_id', 'Rating', 'year','month', 'Tempo'])
        points_df_twic = points_df_twic.astype({'fide_id': int, 'Rating': int, 'year': int, 'month': int, 'Tempo': 'category'})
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
            if spark.catalog.tableExists(SILVER_POINTS) and not spark.sql(f"""
                SELECT 1 FROM {SILVER_POINTS}
                where year = {year} and month = {month} and Tempo = '{tempo}'
                        """).isEmpty():
                continue
            month_name = MONTHS[month-1]
            url = f'https://ratings.fide.com/download/{tempo}_{month_name}{str(year)[2:]}frl.zip'
            if not os.path.exists(BRONZE / f'{tempo}_{month_name}{str(year)[2:]}frl.zip'):
                try:
                    trigger_github(url, remote_path=f"dbfs:{BRONZE / f'{tempo}_{month_name}{str(year)[2:]}frl.zip'}")
                except:
                    print(f"Error with downloading {tempo}_{month_name}{str(year)[2:]}frl.zip not found. Stopping.")
                    return

            col_name = f"{month_name.upper()}{str(year)[2:]}"
            with zipfile.ZipFile(BRONZE / f'{tempo}_{month_name}{str(year)[2:]}frl.zip','r') as z:
                with z.open(z.namelist()[0]) as f:
                    df_fide = pd.read_fwf(f)
                    update_master_player_database(df_fide)
                    points_df_twic= pd.DataFrame({
                    'fide_id': df_fide["ID Number"],
                    'Rating': df_fide[col_name],
                    'year':year,
                    'month': month,
                    'Tempo': tempo})
        
            
            if points_df_twic.empty:
                print(f"No data to process for Year: {year}, Month: {month}, Tempo: {tempo}. Skipping.")
                return
            spark_df = spark.createDataFrame(points_df_twic)
            spark_df.write.format('delta').mode('append').partitionBy('year', 'month').saveAsTable(SILVER_POINTS)
            checkpoint_df = pd.DataFrame({'tempo': [tempo], 'year': [year], 'month': [month]})
            tmp_twic_history_file = pd.read_csv(METADATA)
            tmp_twic_history_file = pd.concat([tmp_twic_history_file, checkpoint_df], ignore_index=True)
            tmp_twic_history_file.to_csv(
                METADATA, 
                index=False, 
            )
        tempos_after_checkpoint = None
os.makedirs(METADATA.parent, exist_ok=True)
dbutils.fs.mkdirs(str(BRONZE))
if not METADATA.exists() or pd.read_csv(METADATA).shape[0] <1:
    latest_year = 2024
    latest_month = 3
    tempos = ['rapid', 'blitz', 'standard']
    df = pd.DataFrame(columns=['tempo', 'year', 'month'])
    df.to_csv(METADATA, index=False)
    #df = df.astype({'tempo': 'category', 'year': int, 'month': int})
else:
    df = pd.read_csv(METADATA)
    df = df.sort_values(by=['year', 'month'], ascending=[False, False])
    latest_rows = df.iloc[0:3]

    latest_year = latest_rows['year'].iloc[0]
    latest_month = latest_rows['month'].iloc[0]
    tempos = latest_rows[(latest_rows['year'] == latest_year) & (latest_rows['month'] == latest_month)]['tempo'].tolist()
print(f"Latest checkpoint - Year: {latest_year}, Month: {latest_month}, Tempos: {tempos}")
download_twic_points(latest_month, latest_year, tempos)
# df = pd.concat([df, df_to_save], ignore_index=True)
# df.to_csv(TWIC_HISTORY_FILE, index=False)
