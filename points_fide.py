import os
from pathlib import Path
import pandas as pd
import requests
import zipfile
from pathlib import Path
months = ['jan','feb','mar','apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
BASE_DIR = Path(__file__).resolve().parent
TWIC_HISTORY_FILE = BASE_DIR / "metadata" / "processed_twic.csv"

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
df = pd.read_csv(TWIC_HISTORY_FILE)
if df.empty:
    latest_year = 2024
    latest_month = 3
else:
    df = df.sort_values(by=['year', 'month'], ascending=[False, False])
    latest_row = df.iloc[0]
    latest_year = latest_row['year']
    latest_month = latest_row['month']
df_to_save = download_twic_points(latest_month, latest_year)
df_sorted = pd.concat([df, df_to_save], ignore_index=True)
df_sorted.to_csv(TWIC_HISTORY_FILE, index=False)
