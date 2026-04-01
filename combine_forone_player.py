import requests
import io
import pandas as pd
import re
from find_eco import find_eco
from typing import cast, BinaryIO
from pathlib import Path
from weather import fetch_weather_data
ALL_COLUMNS = ["Event", "Site", "Date", "White", "Black", "Result",
               "UTCDate", "UTCTime", "WhiteElo", "BlackElo", "TimeControl", "Termination", 
]
BASE_DIR = Path(__file__).resolve().parent

# https://api.chess.com/pub/player/toniejatoty/games/2020/07
# Event, Site, Date, Round, White, Black, Result, CurrentPosition, Timezone, ECO, ECOUrl, UTCDate, UTCTime, WhiteElo, BlackElo,
# TimeControl, Termination, StartTime, EndDate, EndTime, Link, 
# Additional fields are named differently: time_control, end_time (unix), rated, tcn, uuid, initial_setup, fen, time_class, rules,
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
    is_rated = True 


    line = stream.readline()
    while line and not line.strip():
        line = stream.readline()
    
    if not line: return None  


    while line and line.startswith('['):
        match = re.search(r'\[(\w+)\s+"(.*?)"\]', line)
        if match:
            key, content = match.groups()
            if key in ALL_COLUMNS:
                result[key] = content
            elif key == 'Variant' and content != 'Standard':
                variant_flag = False
            if key == 'Event' and 'casual' in content:
                is_rated = False 
        line = stream.readline()


    while line and not line.strip():
        line = stream.readline()

    while line and line.strip():

        clean = re.sub(r'\{.*?\}|\d+\.\.\.', '', line)
        game_moves.append(clean)
        line = stream.readline()

    if not variant_flag:
        return {col: None for col in ALL_COLUMNS}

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

def find_games_by_chesscom_username(username):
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
 
def find_games_by_lichess_username(username):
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
        
        if res is None:
            break
            
        if res != {col: None for col in ALL_COLUMNS}:
            lichess_games.append(res)
            count += 1
            if count % 100 == 0:
                print(f"Downloaded {count} games")
    bullet, blitz, rapid = create_lichess_rating_history(username)
    return pd.DataFrame(lichess_games), bullet, blitz, rapid

def get_player_full_profile_fide(fide_id):

    points_dir = BASE_DIR / "data_warehouse" / "points" / "fide_ratings"
    master_path = BASE_DIR / 'data_warehouse' / 'players' / 'players_master.parquet'
    
    if not points_dir.exists():
        
        return None


    df_ratings = pd.read_parquet(points_dir, engine='pyarrow')
    
    player_history = df_ratings[df_ratings['fide_id'] == int(fide_id)].copy()
    
    if player_history.empty:
        print(f"⚠️ No rating history found for ID: {fide_id}")
        return None

    player_history = player_history.sort_values(by=['year', 'month'], ascending=[False, False])

    if master_path.exists():
        df_master = pd.read_parquet(master_path)
        player_info = df_master[df_master['fide_id'] == int(fide_id)]
        
        if not player_info.empty:
            info = player_info.iloc[0]
            print(f"👤 Player: {info['name']} ({info['federation']}) | Title: {info['title']}")
    
    return player_history

def find_games_by_fide_id(fide_id):
    twic_dir = BASE_DIR / "data_warehouse" / "twic"
    
    if not twic_dir.exists():
        print("TWIC database folder does not exist!")
        return pd.DataFrame()

    print(f"Searching database for FIDE ID: {fide_id}...")
    df = pd.read_parquet(twic_dir, engine='pyarrow')

    fide_id_str = str(fide_id)

    player_games = df[
        (df['WhiteFideId'] == fide_id_str) | 
        (df['BlackFideId'] == fide_id_str)
    ]

    return player_games

lichess_username = 'PolishGegacz'
fide_id = 2016192#1503014

df_twic = find_games_by_fide_id(fide_id)

df_twic_weather = fetch_weather_data(df_twic, "Warsaw")
print(df_twic_weather)

