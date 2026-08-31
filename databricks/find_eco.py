import gc
import re
ECO_PATH ="default.silver_eco"
ECO_DICT = None
MAX_ECO_MOVES = None

def init_eco_dict(spark):
    global ECO_DICT, MAX_ECO_MOVES
    if ECO_DICT is not None and MAX_ECO_MOVES is not None:
        return
    df_eco_global = spark.table(ECO_PATH).toPandas()
    ECO_DICT = dict(zip(df_eco_global['pgn_clean'], df_eco_global['opening_id']))
    MAX_ECO_MOVES = df_eco_global['pgn_clean'].str.split().str.len().max()    
    del df_eco_global
    gc.collect()
    return ECO_DICT, MAX_ECO_MOVES


def find_eco(game_moves_text):
    clean = re.sub(r'\d+\.+\s*', '', game_moves_text)
    clean = re.sub(r'\s*(1-0|0-1|1/2-1/2)\s*$', '', clean).strip()
    
    move_list = clean.split()
    for i in range(min(MAX_ECO_MOVES, len(move_list)), 0, -1):
        current_sequence = " ".join(move_list[:i])
        if current_sequence in ECO_DICT:
            return ECO_DICT[current_sequence]
    return 0 