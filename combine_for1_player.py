import requests
import io
import pandas as pd
import re
from find_eco import find_eco
from typing import cast, BinaryIO
from pathlib import Path
ALL_COLUMNS = ["Event", "Site", "Date", "White", "Black", "Result",
               "UTCDate", "UTCTime", "WhiteElo", "BlackElo", "TimeControl", "Termination", 
]
BASE_DIR = Path(__file__).resolve().parent

# https://api.chess.com/pub/player/toniejatoty/games/2020/07
# Event, Site, Date, Round, White, Black, Result, CurrentPosition, Timezone, ECO, ECOUrl, UTCDate, UTCTime, WhiteElo, BlackElo,
# TimeControl, Termination, StartTime, EndDate, EndTime, Link, 
# Jakoś inaczej time_control, end_time(linuxowe), rated, tcn, uuid, initial_setup, fen, time_class, rules, 
# white:
#    rating, result, @id, username, uuid, 
# black:
#    rating, result, @id, username, uuid,   
# eco


def parse_game_chesscom(stream,stream_time, stream_rated, stream_rules, stream_fen):
    result: dict[str, str| int | None] = {col: None for col in ALL_COLUMNS}
    num_spaces = 0
    game =''
    #print(stream_rated, stream_rules, stream_fen)
    if stream_rated != True:
            return None
    if stream_rules != 'chess':
        return None
    if stream_fen != 'rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq - 0 1':
        return None
    for line in stream: 
        #print(repr(line))       
        key=''
        if line[0] == '[':
            for i in range(1,len(line)):
                if line[i]==' ':
                    content = line[i+1:-2]
                    content = content.strip('"')
                    if key in ALL_COLUMNS:
                        result[key] = content
                    break
                key = key + line[i]
        elif not line[0] == '\n':
            clean_moves = re.sub(r'\{.*?\}|\d+\.\.\.','',line)
            clean_moves = re.sub(r'\s+',' ', clean_moves)
            game = clean_moves
           
        else:
            num_spaces = num_spaces + 1
        if num_spaces == 2:
            result['Moves'] = game
            result['ECO_ID'] = find_eco(game)
            result['time_class'] = stream_time
            
            return result
    if result != {col: None for col in ALL_COLUMNS}:
        result['Moves'] = game
        result['ECO_ID'] = find_eco(game)
        result['time_class'] = stream_time
        return result
    return None

def parse_game_lichess(stream): 
    result: dict[str, str | int | None] = {col: None for col in ALL_COLUMNS}
    game_moves = []
    variant_flag = True
    is_rated = True # Domyślnie, sprawdzimy w nagłówkach

    # 1. Pomiń ewentualne puste linie na początku
    line = stream.readline()
    while line and not line.strip():
        line = stream.readline()
    
    if not line: return None # Koniec strumienia

    # 2. Czytaj nagłówki (zaczynają się od '[')
    while line and line.startswith('['):
        match = re.search(r'\[(\w+)\s+"(.*?)"\]', line)
        if match:
            key, content = match.groups()
            if key in ALL_COLUMNS:
                result[key] = content
            elif key == 'Variant' and content != 'Standard':
                variant_flag = False
            if key == 'Event' and 'casual' in content:
                is_rated = False # Oznaczamy partie towarzyskie
        line = stream.readline()

    # 3. Pomiń pusta linię między nagłówkami a ruchami
    while line and not line.strip():
        line = stream.readline()

    # 4. Czytaj ruchy (aż do kolejnej pustej linii lub końca)
    while line and line.strip():
        # Czyszczenie ruchów
        clean = re.sub(r'\{.*?\}|\d+\.\.\.', '', line)
        game_moves.append(clean)
        line = stream.readline()

    # Filtrowanie wariantów
    if not variant_flag:
        return {col: None for col in ALL_COLUMNS}

    # Łączenie ruchów w jeden ciąg
    full_moves = " ".join(game_moves).replace('\n', ' ').strip()
    result['Moves'] = re.sub(r'\s+', ' ', full_moves)
    result['ECO_ID'] = find_eco(result['Moves'])
    
    if not is_rated: return {col: None for col in ALL_COLUMNS}

    return result

def create_chesscom_rating_history(username, df_chesscom):
    points_df=pd.DataFrame(columns = ['PlayerID', 'Rating', 'Date', 'Tempo'])
    points_df = points_df.astype({'PlayerID': int, 'Rating': int, 'Date': 'datetime64[ns]', 'Tempo': 'category'})
    bullet_games = []
    blitz_games = []
    rapid_games = []
    for  row in df_chesscom.groupby('UTCDate').last().itertuples():
        tempo = row.time_class
        waswhite = row.White == username
        if waswhite:
            rating = row.WhiteElo
        else:
            rating = row.BlackElo
        date = pd.to_datetime(row.Index)
        if tempo == 'bullet':
            bullet_games.append({'Rating': rating, 'Date': date, 'Tempo': 'Bullet'})
        if tempo == 'blitz':
            blitz_games.append({'Rating': rating, 'Date': date, 'Tempo': 'Blitz'})
        if tempo == 'rapid':
            rapid_games.append({'Rating': rating, 'Date': date, 'Tempo': 'Rapid'})
            
    return bullet_games, blitz_games, rapid_games

def find_games_by_chesscom_nick(username):
    chess_games = []
    archives_url = f"https://api.chess.com/pub/player/{username}/games/archives"
    headers = {'User-Agent': 'Chess_ETL'}
    response = requests.get(archives_url, headers=headers)
    if response.status_code !=200:
        print('Error fetching archives:', response.status_code)
        exit()
    archives = response.json()['archives']
    for archive_url in archives:
        archive_response = requests.get(archive_url, headers=headers)
        if archive_response.status_code == 200:
            data = archive_response.json()
            
            for game in data['games']:
                stream = io.StringIO(game['pgn'])
                stream_time = game['time_class']    
                stream_rated = game['rated']
                stream_rules = game['rules']
                stream_fen = game['initial_setup']    
                res = parse_game_chesscom(stream,stream_time, stream_rated, stream_rules, stream_fen ) 
                if res is not None:
                    chess_games.append(res)         
        else:
            print(f"Error downloading {archive_url}: {archive_response.status_code}")
    df = pd.DataFrame(chess_games)
    bullet, blitz, rapid = create_chesscom_rating_history(username, df)
    return df, bullet, blitz, rapid

def create_lichess_rating_history(username):
    points_df=pd.DataFrame(columns = ['PlayerID', 'Rating', 'Date', 'Tempo'])
    points_df = points_df.astype({'PlayerID': int, 'Rating': int, 'Date': 'datetime64[ns]', 'Tempo': 'category'})
    response = requests.get(f"https://lichess.org/api/user/{username}/rating-history")
    bullet_games = []
    blitz_games = []
    rapid_games = []
    if response.status_code ==200:
        for entry in response.json():
            if entry['name'] == 'Bullet':
                for point in entry['points']:
                    bullet_games.append({'Rating': [point[3]], 'Date': [pd.Timestamp(year=point[0], month=point[1]+1, day=point[2])], 'Tempo': ['Bullet']})
            if entry['name'] == 'Blitz':
                for point in entry['points']:
                    blitz_games.append({'Rating': [point[3]], 'Date': [pd.Timestamp(year=point[0], month=point[1]+1, day=point[2])], 'Tempo': ['Blitz']})
            if entry['name'] == 'Rapid':
                for point in entry['points']:
                    rapid_games.append({'Rating': [point[3]], 'Date': [pd.Timestamp(year=point[0], month=point[1]+1, day=point[2])], 'Tempo': ['Rapid']})
    return bullet_games, blitz_games, rapid_games
 
def find_games_by_lichess_nick(username):
    url = f'https://lichess.org/api/games/user/{username}'
    response = requests.get(url, stream=True)
    if response.status_code != 200:
        print('Error fetching games:', response.status_code)
        return pd.DataFrame()
    lichess_games = []
    response.raw.decode_content = True
    stream = io.TextIOWrapper(cast(BinaryIO, response.raw), encoding='utf-8')
    count = 0
    while True:
        res = parse_game_lichess(stream)
        
        if res is None: # Koniec danych w strumieniu
            break
            
        if res != {col: None for col in ALL_COLUMNS}:
            lichess_games.append(res)
            count += 1
            # 3. Widzisz postęp na bieżąco!
            if count % 100 == 0:
                print(f"Pobrano już {count} partii...")
    bullet, blitz, rapid = create_lichess_rating_history(username)
    return pd.DataFrame(lichess_games), bullet, blitz, rapid

def get_player_full_profile_fide(fide_id):

    points_dir = BASE_DIR / "data_warehouse" / "points" / "fide_ratings"
    master_path = BASE_DIR / 'data_warehouse' / 'players' / 'players_master.parquet'
    
    if not points_dir.exists():
        print("❌ Baza rankingów nie istnieje!")
        return None


    df_ratings = pd.read_parquet(points_dir, engine='pyarrow')
    
    player_history = df_ratings[df_ratings['fide_id'] == int(fide_id)].copy()
    
    if player_history.empty:
        print(f"⚠️ Nie znaleziono historii rankingów dla ID: {fide_id}")
        return None

    player_history = player_history.sort_values(by=['year', 'month'], ascending=[False, False])

    if master_path.exists():
        df_master = pd.read_parquet(master_path)
        player_info = df_master[df_master['fide_id'] == int(fide_id)]
        
        if not player_info.empty:
            info = player_info.iloc[0]
            print(f"👤 Gracz: {info['name']} ({info['federation']}) | Tytuł: {info['title']}")
    
    return player_history

def find_games_by_fide_id(fide_id):
    twic_dir = BASE_DIR / "data_warehouse" / "twic"
    
    if not twic_dir.exists():
        print("Folder bazy danych TWIC nie istnieje!")
        return pd.DataFrame()

    print(f"Przeszukiwanie bazy dla FIDE ID: {fide_id}...")
    df = pd.read_parquet(twic_dir, engine='pyarrow')

    fide_id_str = str(fide_id)

    player_games = df[
        (df['WhiteFideId'] == fide_id_str) | 
        (df['BlackFideId'] == fide_id_str)
    ]

    return player_games



username_lichess = 'toniejatoty'
fide_id = 1503014
#print(find_games_by_lichess_nick(username_lichess))
#print(find_games_by_chesscom_nick(username_lichess))
print(find_games_by_fide_id(fide_id))
print(get_player_full_profile_fide(fide_id))








import matplotlib.pyplot as plt

def plot_ratings_separated(chesscom_results, lichess_results, fide_df):
    """
    Tworzy trzy osobne wykresy dla FIDE, Chess.com i Lichess.
    """
    # Tworzymy figurę z 3 podwykresami (3 wiersze, 1 kolumna)
    fig, (ax_fide, ax_cc, ax_li) = plt.subplots(3, 1, figsize=(12, 18))
    plt.subplots_adjust(hspace=0.4) # Odstęp między wykresami

    # --- 1. WYKRES FIDE (Górny) ---
    if fide_df is not None and not fide_df.empty:
        fide_copy = fide_df.copy()
        fide_copy['Date'] = pd.to_datetime(fide_copy[['year', 'month']].assign(day=1))
        for tempo in fide_copy['Tempo'].unique():
            subset = fide_copy[fide_copy['Tempo'] == tempo].sort_values('Date')
            ax_fide.plot(subset['Date'], subset['Rating'], marker='o', label=f'FIDE {tempo.capitalize()}')
        
        ax_fide.set_title("Progresja Rankingu FIDE", fontsize=14, fontweight='bold')
        ax_fide.set_ylabel("Rating Elo", fontsize=12)
        ax_fide.legend(loc='upper left')
        ax_fide.grid(True, linestyle='--', alpha=0.7)

    # --- FUNKCJA POMOCNICZA DO ONLINE ---
    def get_clean_df(data_list):
        if not data_list: return pd.DataFrame()
        flat_data = []
        for entry in data_list:
            # Rozpakowujemy ewentualne listy [wartość] (specyfika Twojego Lichess)
            row = {k: (v[0] if isinstance(v, list) else v) for k, v in entry.items()}
            flat_data.append(row)
        return pd.DataFrame(flat_data).sort_values('Date')

    # --- 2. WYKRES CHESS.COM (Środkowy) ---
    _, cc_bullet, cc_blitz, cc_rapid = chesscom_results
    for data, label in [(cc_bullet, 'Bullet'), (cc_blitz, 'Blitz'), (cc_rapid, 'Rapid')]:
        df = get_clean_df(data)
        if not df.empty:
            ax_cc.plot(df['Date'], df['Rating'], label=label, linewidth=2)
    
    ax_cc.set_title("Historia Rankingu Chess.com", fontsize=14, fontweight='bold')
    ax_cc.set_ylabel("Rating Glicko-2", fontsize=12)
    ax_cc.legend(loc='upper left')
    ax_cc.grid(True, linestyle='--', alpha=0.7)

    # --- 3. WYKRES LICHESS (Dolny) ---
    _, li_bullet, li_blitz, li_rapid = lichess_results
    for data, label in [(li_bullet, 'Bullet'), (li_blitz, 'Blitz'), (li_rapid, 'Rapid')]:
        df = get_clean_df(data)
        if not df.empty:
            ax_li.plot(df['Date'], df['Rating'], label=label, linewidth=2)

    ax_li.set_title("Historia Rankingu Lichess", fontsize=14, fontweight='bold')
    ax_li.set_ylabel("Rating Glicko-2", fontsize=12)
    ax_li.set_xlabel("Data", fontsize=12)
    ax_li.legend(loc='upper left')
    ax_li.grid(True, linestyle='--', alpha=0.7)

    # Wyświetlenie wszystkiego
    plt.show()

# --- URUCHOMIENIE ---
username = 'toniejatoty'
fide_id = 1503014

print("Pobieranie danych...")
# Tu używamy Twoich istniejących funkcji
res_chesscom = find_games_by_chesscom_nick(username)
res_lichess = find_games_by_lichess_nick(username)
res_fide = get_player_full_profile_fide(fide_id)

print("Generowanie 3 osobnych wykresów...")
plot_ratings_separated(res_chesscom, res_lichess, res_fide)