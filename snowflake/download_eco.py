from snowflake.snowpark import Session
import io
import requests
from dotenv import load_dotenv
import os
import pandas as pd
BRONZE = '@INZYNIERKA.BRONZE.ECO'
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
    print(f"Trying to download eco ...")
    df_eco = pd.read_parquet("hf://datasets/Lichess/chess-openings/data/train-00000-of-00001.parquet")
    parquet_buffer = io.BytesIO()
    df_eco.to_parquet(parquet_buffer, index=False)
    parquet_buffer.seek(0)

    session.file.put_stream(parquet_buffer, f'{BRONZE}/eco.parquet', auto_compress=False)
except Exception as e:
    print(f"Error occurred: {e}")
