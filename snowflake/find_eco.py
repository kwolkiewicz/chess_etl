import gc
import re
ECO_DICT = None
MAX_ECO_MOVES = 0
def init_eco_dict(session):
    SILVER = 'INZYNIERKA.SILVER.ECO'
    df_eco_global = session.table(SILVER).to_pandas()
    df_eco_global.columns = [col.lower() for col in df_eco_global.columns]
    global ECO_DICT, MAX_ECO_MOVES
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
    return 0 