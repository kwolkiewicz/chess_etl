%pip install -r /Workspace/Users/konrad.wolkiewicz@o2.pl/chess_etl/files/chess_etl/requirements.txt
import pandas as pd
from pathlib import Path
import os

ECO_DIR = Path("/Volumes/workspace/default/data_warehouse/eco")
ECO_FILE = ECO_DIR / "chess_openings.parquet"
if not ECO_FILE.exists():
    os.makedirs(ECO_DIR, exist_ok=True)
    df_eco = pd.read_parquet("hf://datasets/Lichess/chess-openings/data/train-00000-of-00001.parquet")
    df_eco['pgn_clean'] = (
        df_eco['pgn']
        .str.replace(r'\d+\.+\s*', '', regex=True)
        .str.strip() 
    )
    df_eco.insert(0, 'opening_id', range(1, len(df_eco) + 1))
    df_eco = df_eco[['opening_id','eco', 'name','pgn_clean']]
    
    df_eco.to_parquet(ECO_FILE, engine='pyarrow', index=False)
    #print(df_eco.head(2))

else:
    print("ECO file already exists. Skipping processing.")
