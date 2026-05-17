from snowflake.snowpark.context import get_active_session
SILVER = "INZYNIERKA.SILVER.ECO" 
BRONZE = "@INZYNIERKA.BRONZE.ECO/eco.parquet"
exists = False
session = get_active_session()
session.sql("USE DATABASE INZYNIERKA").collect()
session.sql("USE SCHEMA BRONZE").collect()
try:
    session.table(SILVER).limit(1).collect()
    exists = True
except Exception as e:
    exists = False

if not exists:
    df_snowpark_raw = session.read.parquet(BRONZE)
    df_snowpark_filtered = df_snowpark_raw.select('eco', 'name')
    df_eco = df_snowpark_filtered.to_pandas()
    df_eco['pgn_clean'] = (
        df_eco['pgn']
        .str.replace(r'\d+\.+\s*', '', regex=True)
        .str.strip() 
    )
    df_eco.insert(0, 'opening_id', range(1, len(df_eco) + 1))
    df_eco = df_eco[['opening_id','eco', 'name','pgn_clean']]
    df_snowpark = session.create_dataframe(df_eco)
    df_snowpark.write.mode('overwrite').save_as_table(SILVER)
else:
    print("ECO file already exists. Skipping processing.")
