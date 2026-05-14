import os
from pathlib import Path
import pandas as pd
import zipfile
from pathlib import Path
import shutil
from inzynier.chess_etl.databricks.download_file_using_github_action import trigger_github
import time
months = ['jan','feb','mar','apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
tempos = ["rapid", "blitz", "standard"]
WORKSPACE_PATH = Path("/Volumes/workspace/default")
VOLUME_PATH = WORKSPACE_PATH / "data_warehouse"
PLAYER_PATH = VOLUME_PATH / 'players' / 'players_master.parquet'
POINTS_TMP = VOLUME_PATH / 'tmp' / 'points'
POINTS_FINAL = VOLUME_PATH / 'points'
TWIC_HISTORY_FILE = WORKSPACE_PATH / "metadata" / "processed_points.csv"
LOCAL_PATH = WORKSPACE_PATH / "tmp" / "tmp_file"

def moves_files_from_tmp_to_final(src, dst):
    src = Path(src)
    dst = Path(dst)
    dst.mkdir(parents=True, exist_ok=True)
    for item in src.iterdir():
        target = dst / item.name
        if target.exists():
            for subitem in item.iterdir():
                shutil.move(str(subitem), str(target / subitem.name))
            shutil.rmtree(item)
        else:
            shutil.move(str(item), str(target))
def update_master_player_database(new_month_df):
    new_players = new_month_df[['ID Number', 'Name', 'Fed', 'Sex', 'Tit', 'B-day']].copy()
    new_players.columns = ['fide_id', 'name', 'federation', 'gender', 'title', 'birth_year']
    
    new_players = new_players.drop_duplicates(subset=['fide_id'])

    if PLAYER_PATH.exists():
        old_master = pd.read_parquet(PLAYER_PATH)
        combined = pd.concat([old_master, new_players], ignore_index=True)
        final_master = combined.drop_duplicates(subset=['fide_id'], keep='last')
        
    else:
        final_master = new_players

    os.makedirs(PLAYER_PATH.parent, exist_ok=True)
    final_master.to_parquet(PLAYER_PATH, index=False)
    
    return 
def download_twic_points(month,year):
    points_df_twic=pd.DataFrame(columns = ['fide_id', 'Rating', 'year','month', 'Tempo'])
    points_df_twic = points_df_twic.astype({'fide_id': int, 'Rating': int, 'year': int, 'month': int, 'Tempo': 'category'})
    while True:
        month +=1
        if month == 13:
            month = 1
            year +=1
        for tempo in tempos:            
            month_name = months[month-1]
            url = f'https://ratings.fide.com/download/{tempo}_{month_name}{str(year)[2:]}frl.zip'
            try:
                trigger_github(url)
                while not os.path.exists(LOCAL_PATH):
                    parent_dir = os.path.dirname(LOCAL_PATH)
                    if os.path.exists(parent_dir):
                        os.listdir(parent_dir) 
                        time.sleep(10)        

                col_name = f"{month_name.upper()}{str(year)[2:]}"
                with zipfile.ZipFile(LOCAL_PATH,'r') as z:
                    with z.open(z.namelist()[0]) as f:
                        df_fide = pd.read_fwf(f)
                        update_master_player_database(df_fide)
                        points_df_twic=pd.concat([points_df_twic, pd.DataFrame({
                        'fide_id': df_fide["ID Number"],
                        'Rating': df_fide[col_name],
                        'year':year,
                        'month': month,
                        'Tempo': tempo})], ignore_index=True)
                os.remove(LOCAL_PATH)
            
            except: 
                os.makedirs(POINTS_TMP, exist_ok=True)
                if points_df_twic.empty:
                    return
                for tempo in tempos:
                    if not tempo in points_df_twic['Tempo'].unique():
                        return
                points_df_twic.to_parquet(
                POINTS_TMP,
                engine='pyarrow',
                index=False,
                partition_cols=['year', 'month']
                )
                moves_files_from_tmp_to_final(POINTS_TMP, POINTS_FINAL)
                for tempo in tempos:
                    checkpoint_df = pd.DataFrame({'tempo': [tempo], 'year': [year], 'month': [month]})
                    tmp_twic_history_file = pd.read_csv(TWIC_HISTORY_FILE)
                    tmp_twic_history_file = pd.concat([tmp_twic_history_file, checkpoint_df], ignore_index=True)
                    tmp_twic_history_file.to_csv(
                        TWIC_HISTORY_FILE, 
                        index=False, 
                    )
                return

        os.makedirs(POINTS_TMP, exist_ok=True)
        points_df_twic.to_parquet(
        POINTS_TMP,
        engine='pyarrow',
        index=False,
        partition_cols=['year', 'month']
        )
        moves_files_from_tmp_to_final(POINTS_TMP, POINTS_FINAL)
        
        for tempo in tempos:
            checkpoint_df = pd.DataFrame({'tempo': [tempo], 'year': [year], 'month': [month]})
            tmp_twic_history_file = pd.read_csv(TWIC_HISTORY_FILE)
            tmp_twic_history_file = pd.concat([tmp_twic_history_file, checkpoint_df], ignore_index=True)
            tmp_twic_history_file.to_csv(
                TWIC_HISTORY_FILE, 
                index=False,
            )
        points_df_twic=pd.DataFrame(columns = ['fide_id', 'Rating', 'year','month', 'Tempo'])
        points_df_twic = points_df_twic.astype({'fide_id': int, 'Rating': int, 'year': int, 'month': int, 'Tempo': 'category'})
os.makedirs(TWIC_HISTORY_FILE.parent, exist_ok=True)

if not TWIC_HISTORY_FILE.exists() or pd.read_csv(TWIC_HISTORY_FILE).shape[0] <=1:
    latest_year = 2024
    latest_month = 3
    df = pd.DataFrame(columns=['tempo', 'year', 'month'])
    df.to_csv(TWIC_HISTORY_FILE, index=False)
    #df = df.astype({'tempo': 'category', 'year': int, 'month': int})
else:
    df = pd.read_csv(TWIC_HISTORY_FILE)
    df = df.sort_values(by=['year', 'month'], ascending=[False, False])
    latest_row = df.iloc[0]
    latest_year = latest_row['year']
    latest_month = latest_row['month']
download_twic_points(latest_month, latest_year)
# df = pd.concat([df, df_to_save], ignore_index=True)
# df.to_csv(TWIC_HISTORY_FILE, index=False)
