from snowflake.snowpark import Session
import io
import requests
from dotenv import load_dotenv
import os
BRONZE = '@INZYNIERKA.BRONZE.POINTS'
TEMPOS = ["rapid", "blitz", "standard"]
months = ['jan','feb','mar','apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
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
    files_bronze.sort(key = lambda x: (x['name'].split('frl.zip')[0][-2:],
                                       months.index(x['name'].split('frl.zip')[0][-5:-2])),
                                        reverse=True)
    #print(files_bronze)
    tempos = []
    last_year = files_bronze[0]['name'].split('frl.zip')[0][-2:]
    last_month = months.index(files_bronze[0]['name'].split('frl.zip')[0][-5:-2]) + 1
    for file in files_bronze[0:3]:
        if file['name'].split('frl.zip')[0][-2:] == last_year and \
        file['name'].split('frl.zip')[0][-5:-2] == months[last_month-1]:
            tempos.append(file['name'].split('_')[0].split('/')[1])
        else:
            break
    tmp_tempos = TEMPOS.copy()
    for tempo in tempos:
        tmp_tempos.remove(tempo)
    tempos = tmp_tempos
    last_year = 2000 + int(last_year)
    last_month = int(last_month)
except:
    last_year = 2024
    last_month = 3
    tempos = TEMPOS.copy()
try:
    while True:
        last_month +=1
        if last_month == 13:
            last_month = 1
            last_year +=1
        if len(tempos) !=0 :
            for tempo in tempos:
                print(f"Trying to download file year = {last_year}, month = {last_month}, tempo = {tempo}...")
                month_name = months[last_month-1]
                url = f'https://ratings.fide.com/download/{tempo}_{month_name}{str(last_year)[2:]}frl.zip'
                response = requests.get(url)
                response.raise_for_status()
                content = io.BytesIO(response.content)
                session.file.put_stream(content, f'{BRONZE}/{tempo}_{month_name}{str(last_year)[2:]}frl.zip', auto_compress=False)
        tempos = TEMPOS.copy()

except Exception as e:
    print(f"Error occurred: {e}")
    print(f'File year = {last_year}, month = {last_month}, tempo = {tempo} not found. Stopping.')

