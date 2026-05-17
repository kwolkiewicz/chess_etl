from snowflake.snowpark import Session
import io
import requests
from dotenv import load_dotenv
import os
BRONZE = '@INZYNIERKA.BRONZE.TWIC'
HEADERS = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'}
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
    files_bronze.sort(key = lambda x: x['name'])
    #print(files_bronze)
    last_file = files_bronze[-1]['name'].split('.')[0].split('/')[-1]
    last_file = int(last_file)
    #print(last_file)
except:
    last_file = 1635
try:
    while True:
        last_file +=1
        print(f"Trying to download file twic{last_file}g.zip...")
        url = f'https://theweekinchess.com/zips/twic{last_file}g.zip'
        response = requests.get(url, headers=HEADERS)
        response.raise_for_status()
        content = io.BytesIO(response.content)
        session.file.put_stream(content, f'{BRONZE}/{last_file}.zip', auto_compress=False)
except Exception as e:
    print(f"Error occurred: {e}")
    print(f'File {last_file} not found. Stopping.')

