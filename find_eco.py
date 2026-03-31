from anyio import Path
import gc
import pandas as pd
from pathlib import Path
import re
BASE_DIR = Path(__file__).resolve().parent
ECO_PATH = BASE_DIR / "data_warehouse" /"eco" / "chess_openings.parquet"
df_eco_global = pd.read_parquet(ECO_PATH)
ECO_DICT = dict(zip(df_eco_global['pgn_clean'], df_eco_global['opening_id']))
MAX_ECO_MOVES = df_eco_global['pgn_clean'].str.split().str.len().max()
del df_eco_global
gc.collect()

def find_eco(game_moves_text):
    clean = re.sub(r'\d+\.+\s*', '', game_moves_text)
    clean = re.sub(r'\s*(1-0|0-1|1/2-1/2)\s*$', '', clean).strip()
    
    move_list = clean.split()
    for i in range(min(MAX_ECO_MOVES, len(move_list)), 0, -1):
        current_sequence = " ".join(move_list[:i])
        if current_sequence in ECO_DICT:
            return ECO_DICT[current_sequence]
    return "No opening found" 