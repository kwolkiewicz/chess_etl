%pip install -r /Workspace/Users/konrad.wolkiewicz@o2.pl/inzynierka/chess_etl/requirements.txt
import pandas as pd
from pathlib import Path
import os

BRONZE = Path("/Volumes/workspace/default/bronze/eco")
SILVER = 'default.silver_eco'
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.bronze")
if not spark.catalog.tableExists(SILVER):
    os.makedirs(BRONZE, exist_ok=True)
    if not (BRONZE / "eco.parquet").exists():
        df_eco = pd.read_parquet("hf://datasets/Lichess/chess-openings/data/train-00000-of-00001.parquet")
        df_eco.to_parquet(BRONZE / "eco.parquet", index=False)
    else:
        df_eco = pd.read_parquet(BRONZE / "eco.parquet")
    df_eco['pgn_clean'] = (
        df_eco['pgn']
        .str.replace(r'\d+\.+\s*', '', regex=True)
        .str.strip() 
    )
    df_eco.insert(0, 'opening_id', range(1, len(df_eco) + 1))
    df_eco = df_eco[['opening_id','eco', 'name','pgn_clean']]
    spark_df = spark.createDataFrame(df_eco)
    spark_df.write.format('delta').mode('overwrite').saveAsTable(SILVER)
    #print(df_eco.head(2))

else:
    print("ECO file already exists. Skipping processing.")
