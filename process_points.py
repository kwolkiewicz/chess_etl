import os
from pathlib import Path
import pandas as pd
import requests
import zipfile
from pathlib import Path
months = ['jan','feb','mar','apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
BASE_DIR = Path(__file__).resolve().parent
TWIC_HISTORY_FILE = BASE_DIR / "metadata" / "processed_points.csv"
def update_master_player_database(new_month_df):
    master_path = BASE_DIR / 'data_warehouse' / 'players' / 'players_master.parquet'
    new_players = new_month_df[['ID Number', 'Name', 'Fed', 'Sex', 'Tit', 'B-day']].copy()
    new_players.columns = ['fide_id', 'name', 'federation', 'gender', 'title', 'birth_year']
    
    new_players = new_players.drop_duplicates(subset=['fide_id'])

    if master_path.exists():
        #print("📚 Wczytuję istniejącą bazę graczy...")
        old_master = pd.read_parquet(master_path)
        
        combined = pd.concat([old_master, new_players], ignore_index=True)
        final_master = combined.drop_duplicates(subset=['fide_id'], keep='last')
        
        added_count = len(final_master) - len(old_master)
        #print(f"✨ Dodano {added_count} nowych graczy do bazy.")
    else:
        #print("🆕 Tworzę bazę Master Player od zera.")
        final_master = new_players

    # 3. Zapisujemy z powrotem
    os.makedirs(master_path.parent, exist_ok=True)
    final_master.to_parquet(master_path, index=False)
    
    #print(f"💾 Baza Master zawiera teraz {len(final_master)} unikalnych rekordów.")
    return 
def download_twic_points(month,year):
    points_df_twic=pd.DataFrame(columns = ['fide_id', 'Rating', 'year','month', 'Tempo'])
    points_df_twic = points_df_twic.astype({'fide_id': int, 'Rating': int, 'year': int, 'month': int, 'Tempo': 'category'})
    df_to_save = pd.DataFrame(columns=['tempo', 'year', 'month'])
    df_to_save = df_to_save.astype({'tempo': 'category', 'year': int, 'month': int})
    script_dir = BASE_DIR / "data_warehouse" / "points"
    while True:
        month +=1
        if month == 13:
            month = 1
            year +=1
        for tempo in ["rapid", "blitz", "standard"]:            
            month_name = months[month-1]
            url = f'https://ratings.fide.com/download/{tempo}_{month_name}{str(year)[2:]}frl.zip'
            filename = f"{tempo}_{month_name}{year}frl.zip"
            path = script_dir / filename
            response = requests.get(url)
            os.makedirs(script_dir, exist_ok=True)
            if response.status_code == 200:
                with open(path, 'wb') as f:
                    f.write(response.content)

                col_name = f"{month_name.upper()}{str(year)[2:]}"
                with zipfile.ZipFile(path,'r') as z:
                    with z.open(z.namelist()[0]) as f:
                        df_fide = pd.read_fwf(f)
                        update_master_player_database(df_fide)
                        points_df_twic=pd.concat([points_df_twic, pd.DataFrame({
                        'fide_id': df_fide["ID Number"],
                        'Rating': df_fide[col_name],
                        'year':year,
                        'month': month,
                        'Tempo': tempo})], ignore_index=True)
                os.remove(path)
                
                df_to_save = pd.concat([df_to_save, pd.DataFrame({
                    'tempo': [tempo],
                    'year': [year],
                    'month': [month]
                })], ignore_index=True)
            
            else: 
                output_dir = script_dir / "fide_ratings"
                os.makedirs(output_dir, exist_ok=True)
                points_df_twic.to_parquet(
                output_dir,
                engine='pyarrow',
                index=False,
                partition_cols=['year', 'month']
                )
                return df_to_save

        output_dir = script_dir / "fide_ratings"
        os.makedirs(output_dir, exist_ok=True)
        points_df_twic.to_parquet(
        output_dir,
        engine='pyarrow',
        index=False,
        partition_cols=['year', 'month']
        )
        points_df_twic=pd.DataFrame(columns = ['fide_id', 'Rating', 'year','month', 'Tempo'])
        points_df_twic = points_df_twic.astype({'fide_id': int, 'Rating': int, 'year': int, 'month': int, 'Tempo': 'category'})
os.makedirs(TWIC_HISTORY_FILE.parent, exist_ok=True)

if not TWIC_HISTORY_FILE.exists():
    latest_year = 2024
    latest_month = 3
    df = pd.DataFrame(columns=['tempo', 'year', 'month'])
    df = df.astype({'tempo': 'category', 'year': int, 'month': int})
else:
    df = pd.read_csv(TWIC_HISTORY_FILE)
    df = df.sort_values(by=['year', 'month'], ascending=[False, False])
    latest_row = df.iloc[0]
    latest_year = latest_row['year']
    latest_month = latest_row['month']
df_to_save = download_twic_points(latest_month, latest_year)
df = pd.concat([df, df_to_save], ignore_index=True)
df.to_csv(TWIC_HISTORY_FILE, index=False)
