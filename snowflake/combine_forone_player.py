import io
import pandas as pd
import re
# from find_eco import find_eco
# from weather import fetch_weather_data
import requests
from snowflake.snowpark.context import get_active_session
from snowflake.snowpark import functions as F
ALL_COLUMNS = ["Event", "Site", "Date", "White", "Black", "Result",
               "UTCDate", "UTCTime", "WhiteElo", "BlackElo", "TimeControl", "Termination", 
]
SILVER_PATH = 'INZYNIERKA.SILVER'
session = get_active_session()
session.use_database('INZYNIERKA')
session.use_schema('SILVER')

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
    headers = {'User-Agent': 'Chess_ETL'}
    response = requests.get(archives_url, headers=headers)
    if response.status_code !=200:
        print('Error fetching archives:', response.status_code)
        return pd.DataFrame(), pd.DataFrame()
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
    ratings = pd.DataFrame(bullet + blitz + rapid)
    return df, ratings

def create_lichess_rating_history(games, username):
    games_with_color = games.withColumn('user_rating',
                                        F.when(F.col('"White"') == username, F.col('"WhiteElo"'))
                                        .when(F.col('"Black"') == username, F.col('"BlackElo"')))
    split_time_control = F.split(F.col('"TimeControl"'), F.lit('+'))
    base_sec = split_time_control.getItem(0)
    increment_sec = split_time_control.getItem(1)
    total_time_sec = base_sec + 40 * increment_sec
    games_with_tempo = games_with_color.withColumn('"Tempo"', 
                            F.when(total_time_sec <180, F.lit('Bullet')).
                            when(total_time_sec <480, F.lit('Blitz')).
                            when(total_time_sec <1500, F.lit('Rapid')).
                            otherwise(F.lit('Classical')))
    result = games_with_tempo.group_by('"Date"', '"Tempo"').agg(F.mean('user_rating').alias('Rating')).\
    withColumn('Source', F.lit('lichess')).orderBy('"Date"')
    return result
def find_games_by_lichess_username(username):
    lichess_path = f"{SILVER_PATH}.LICHESS"
    games = session.sql(f"""SELECT * FROM {lichess_path} WHERE "White" = '{username}' OR "Black" = '{username}'""")
    
    ratings = create_lichess_rating_history(games, username)
    return games.toPandas(), ratings.toPandas()

def get_player_full_profile_fide(fide_id):
    
    table_path = f"{SILVER_PATH}.POINTS" 
    player_history_snowflake = session.sql(f"""SELECT * FROM {table_path} WHERE "fide_id" = {fide_id}""")
    player_history = player_history_snowflake.toPandas()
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
    table_path = f"{SILVER_PATH}.TWIC"
    print(f"Searching database for FIDE ID: {fide_id}...")
    spark_df = session.sql(f"""SELECT * FROM {table_path} WHERE "White" = {fide_id} OR "Black" = {fide_id}""")
    player_games = spark_df.toPandas()
    player_games = player_games.drop(columns=['year', 'month', 'day'])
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
games, points = get_player_info(lichess_username='toniejatoty', chesscom_username='toniejatoty', fide_id=2016192)
print(points)
