import requests
import io
import pandas as pd
import re
from find_eco import find_eco
import os
from pathlib import Path
from weather import fetch_weather_data
from download_file_using_github_action import trigger_github
import json
from pyspark.sql import functions as F
ALL_COLUMNS = ["Event", "Site", "Date", "White", "Black", "Result",
               "UTCDate", "UTCTime", "WhiteElo", "BlackElo", "TimeControl", "Termination", 
]
WORKSPACE_PATH = Path("/Volumes/workspace/default")
TMP_PATH = WORKSPACE_PATH / "tmp" / "tmp_file"

# https://api.chess.com/pub/player/toniejatoty/games/2020/07
# Event, Site, Date, Round, White, Black, Result, CurrentPosition, Timezone, ECO, ECOUrl, UTCDate, UTCTime, WhiteElo, BlackElo,
# TimeControl, Termination, StartTime, EndDate, EndTime, Link, 
# Additional fields are named differently: time_control, end_time (unix), rated, tcn, uuid, initial_setup, fen, time_class, rules,
# white:
#    rating, result, @id, username, uuid, 
# black:
#    rating, result, @id, username, uuid,   
# eco

# https://lichess.org/api/user/toniejatoty/games/user/PolishGegacz
#Event, Site, Date, Round, White, Black, Result, GameId, UTCDate, 
#UTCTime, WhiteElo, BlackElo, WhiteRatingDiff, BlackRatingDiff,
#  Variant, TimeControl, Eco, Termination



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
        result['Source'] = 'chesscom'
        return result
    return None

def parse_game_lichess(stream, source): 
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
    result['Source'] = source
    event_val = str(result.get('Event') or "")
    event_parts = event_val.split(' ')
    result['time_class'] = event_parts[1]  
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
        date = pd.to_datetime(row.Index).date()
        if tempo == 'bullet':
            bullet_games.append({'Rating': rating, 'Date': date, 'Tempo': 'Bullet', 'Source': 'chesscom'})
        if tempo == 'blitz':
            blitz_games.append({'Rating': rating, 'Date': date, 'Tempo': 'Blitz', 'Source': 'chesscom'})
        if tempo == 'rapid':
            rapid_games.append({'Rating': rating, 'Date': date, 'Tempo': 'Rapid', 'Source': 'chesscom'})
            
    return bullet_games, blitz_games, rapid_games

def find_games_by_chesscom_username(username):
    if not username:
        return pd.DataFrame(), pd.DataFrame()
    chess_games = []
    archives_url = f"https://api.chess.com/pub/player/{username}/games/archives"
    try:
        trigger_github(archives_url, use_proxy = True, stream_download=False)
        with open(TMP_PATH, 'r') as f:
            archives_data = json.load(f)
            archives = archives_data.get('archives', [])
        for archive_url in archives:
            trigger_github(archive_url, use_proxy = True, stream_download=False)
            with open(TMP_PATH, 'r') as archive_file:
                data = json.load(archive_file)
                for game in data['games']:
                    stream = io.StringIO(game['pgn'])
                    stream_time = game['time_class']    
                    stream_rated = game['rated']
                    stream_rules = game['rules']
                    stream_fen = game['initial_setup']    
                    res = parse_game_chesscom(stream,stream_time, stream_rated, stream_rules, stream_fen ) 
                    if res is not None:
                        chess_games.append(res) 
    except:
        print(f"Error fetching game archives for {username} from Chess.com.")
        return pd.DataFrame(), pd.DataFrame()

    df = pd.DataFrame(chess_games)
    bullet, blitz, rapid = create_chesscom_rating_history(username, df)
    ratings = pd.DataFrame(bullet + blitz + rapid)
    return df, ratings

def create_lichess_rating_history(games, username):
    games_with_color = games.withColumn('user_rating', F.when(F.col('White') == username, F.col('WhiteElo')).when(F.col('Black') == username, F.col('BlackElo')))
    result = games_with_color.groupBy('Date').agg({'user_rating': 'mean'}).orderBy('Date')
    return result
def find_games_by_lichess_username(username):

    path = WORKSPACE_PATH / "data_warehouse" / "lichess"

    df = spark.read.format("parquet").load(path)
    games = df.filter((F.col('White') == username) | (F.col('Black') == username))
    
    ratings = create_lichess_rating_history(games, username)
    
    return games.toPandas(), ratings.toPandas()

def get_player_full_profile_fide(fide_id):

    points_dir = WORKSPACE_PATH / "data_warehouse" / "points"
    #master_path = BASE_DIR / 'data_warehouse' / 'players' / 'players_master.parquet'
    
    if not points_dir.exists():
        return pd.DataFrame()


    df_ratings = pd.read_parquet(points_dir, engine='pyarrow')
    
    player_history = df_ratings[df_ratings['fide_id'] == int(fide_id)].copy()
    
    if player_history.empty:
        print(f"⚠️ No rating history found for ID: {fide_id}")
        return pd.DataFrame()

    player_history = player_history.sort_values(by=['year', 'month'], ascending=[False, False])
    player_history['day'] =1
    player_history['Date'] = pd.to_datetime(player_history[['year', 'month','day']]).dt.date
    player_history = player_history.drop(columns=['fide_id', 'year', 'month', 'day'])
    player_history['Source'] = 'fide'
    #if master_path.exists():
        #df_master = pd.read_parquet(master_path)
        # player_info = df_master[df_master['fide_id'] == int(fide_id)]
        
        # if not player_info.empty:
        #     info = player_info.iloc[0]
        #     print(f"👤 Player: {info['name']} ({info['federation']}) | Title: {info['title']}")
    
    return player_history

def find_games_by_fide_id(fide_id):
    twic_dir = WORKSPACE_PATH / "data_warehouse" / "twic"
    
    if not twic_dir.exists():
        print("TWIC database folder does not exist!")
        return pd.DataFrame()

    print(f"Searching database for FIDE ID: {fide_id}...")
    df = pd.read_parquet(twic_dir, engine='pyarrow')
    df = df.drop(columns=['year', 'month', 'day'])

    fide_id_str = str(fide_id)

    player_games = df[(df['White'] == fide_id_str) | 
        (df['Black'] == fide_id_str)].copy()
    player_games['Source'] = 'fide'

    return player_games

def get_player_info(lichess_username=None, chesscom_username=None, fide_id=None, city = "Warsaw"):
    df_lichess = lichess_ratings = df_chesscom = chesscom_ratings = df_fide_history = df_twic_games = pd.DataFrame()
    if lichess_username:
        df_lichess, lichess_ratings = find_games_by_lichess_username(lichess_username)
    if chesscom_username:
        df_chesscom, chesscom_ratings = find_games_by_chesscom_username(chesscom_username)
    if fide_id:
        df_fide_history = get_player_full_profile_fide(fide_id)
        df_twic_games = find_games_by_fide_id(fide_id)
    
    games = pd.concat([df_lichess, df_chesscom, df_twic_games], ignore_index=True)
    points = pd.concat([lichess_ratings, chesscom_ratings, df_fide_history], ignore_index=True)
    games_with_weather = fetch_weather_data(games, city)    
    return   games_with_weather, points

# games, points = get_player_info(lichess_username='PolishGegacz', chesscom_username='toniejatoty', fide_id=2016192)
# print(games)
# print(points)



# lichess_username = 'PolishGegacz'
# chesscom_username = 'toniejatoty'
fide_id = 2016192#1503014
# print(f'Processing_lichess')
# if lichess_username is not None:
#     df_lichess, lichess_ratings = find_games_by_lichess_username(lichess_username)
# print(f'Processing_chesscom')

# if chesscom_username is not None:
#     df_chesscom, chesscom_ratings = find_games_by_chesscom_username(chesscom_username)
# if fide_id is not None:
#     df_fide_history = get_player_full_profile_fide(fide_id)
#     df_twic_games = find_games_by_fide_id(fide_id)
# df_games = pd.concat([df_lichess, df_chesscom, df_twic_games], ignore_index=True)


# print(f'df_games: {df_games}')
# df_twic_weather = fetch_weather_data(df_twic_games, "Warsaw")
# print(df_twic_weather)
games, points = get_player_info(chesscom_username='toniejatoty', fide_id=2016192)
print(points)
