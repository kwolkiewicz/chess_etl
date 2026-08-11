from snowflake.snowpark import Session
import tempfile
import requests
from tqdm import tqdm
from dotenv import load_dotenv
import os
BRONZE = '@INZYNIERKA.BRONZE.LICHESS'
CHUNKSIZE = 1024 *1024 * 64
load_dotenv()
connection_parameters = {
    "account": os.getenv("account"),
    "user": os.getenv("user"),
    "password": os.getenv("password"),
    "role": os.getenv("role"),
    "warehouse": os.getenv("warehouse"),
    "database": os.getenv("database"),
    "schema": os.getenv("schema")}
session = Session.builder.configs(connection_parameters).create()
session.sql(f"CREATE STAGE IF NOT EXISTS {BRONZE.lstrip('@')}").collect()

try:
    files_bronze = session.sql(f"LIST {BRONZE}").collect()
    files_bronze.sort(key = lambda x: (x['name'].split('.pgn.zst')[0].split('_')[-1][0:4],x['name'].split('.pgn.zst')[0].split('_')[-1][-2:] ), reverse=True)
    #print(files_bronze)
    last_file = files_bronze[0]
    year = int(last_file['name'].split('.pgn.zst')[0].split('_')[-1][0:4])
    month = int(last_file['name'].split('.pgn.zst')[0].split('_')[-1][-2:])
except:
    year = 2026
    month = 2
try:
    while True:

        month +=1
        if month > 12:
            month = 1
            year +=1
        month_str = str(month)
        if month < 10:
            month_str = '0' + month_str
        print(f"Trying to download file for Year: {year}, Month: {month}...")
        url = f"https://database.lichess.org/standard/lichess_db_standard_rated_{year}-{month_str}.pgn.zst"
        local_path = os. path.join(tempfile.gettempdir(), f'lichess_db_standard_rated_{year}-{month_str}.pgn.zst')
        response = requests.get(url, stream = True, timeout = 30)
        response.raise_for_status()
        total_size = int(response.headers['content-length'])
        with open(local_path, 'wb') as f, tqdm(total=total_size, unit='B', unit_scale = True, desc=f'Downloading {year}-{month_str}',unit_divisor = 1024) as bar:
            for chunk in response.iter_content(chunk_size = CHUNKSIZE):
                if chunk:
                    f.write(chunk)
                    bar.update(len(chunk))
        print(f'Downloaded file for Year: {year}, Month: {month}. Uploading to Snowflake...')
        session.file.put(local_path, f'{BRONZE}', auto_compress=False)
        print(f'Uploaded file for Year: {year}, Month: {month} to Snowflake. Removing local file...')
        os.remove(local_path)
except Exception as e:
    print(f"Error occurred: {e}")
    print(f"File for Year: {year}, Month: {month} not found. Stopping.")
