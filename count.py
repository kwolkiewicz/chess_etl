#twic
import zipfile
import io
import pandas as pd
import re
zip_path = r"C:\Users\konra\Desktop\vscode\inzynier\chess_analyzer\data\twic\twic1625g.zip"
def parse_game(stream, source = 'twic'):
    result = {}
    num_spaces = 0
    game =''
    for line in stream: 
        #print(line)       
        key=''
        if line[0] == '[':
            for i in range(1,len(line)):
                if line[i]==' ':
                    content = line[i+1:-2]
                    content = content.strip('"')
                    result[key] = content
                    break
                key = key + line[i]
        elif not line[0] == '\n' and source == 'twic':
            game=game + line[:-1] + ' '
        elif not line[0] == '\n' and source == 'lichess':
            clean_moves = re.sub(r'\{.*?\}|\d+\.\.\.','',line)
            clean_moves = re.sub(r'\s+',' ', clean_moves)
            game = clean_moves
            #print(clean_moves)

        else:
            num_spaces = num_spaces + 1
        if num_spaces == 2:
            result['Moves'] = game
            return result

with zipfile.ZipFile(zip_path,'r') as z:
    df_twic =pd.DataFrame()
    for file in z.namelist():
        with z.open(file) as f:
            stream = io.TextIOWrapper(f, encoding='latin-1')
            while stream:
                res = parse_game(stream)
                df_twic = pd.concat([df_twic, pd.DataFrame([res])], ignore_index=True)
                #print(df)

#lichess
import zstandard as zstd
import io
file_path =r"C:\Users\konra\Desktop\vscode\inzynier\chess_analyzer\data\lichess_db_standard_rated_2026-02 (1).pgn.zst"
df_lichess = pd.DataFrame()
with open(file_path,'rb') as f:
    dctx = zstd.ZstdDecompressor()

    with dctx.stream_reader(f) as reader:
        stream = io.TextIOWrapper(reader, encoding='utf-8')
        while stream:
            res =parse_game(stream, 'lichess')
            df_lichess = pd.concat([df_lichess, pd.DataFrame([res])], ignore_index=True)
            print(df_lichess)       
        #for i,line in enumerate(stream):
            # chesscom
import requests
username = 'toniejatoty' 
output_file = r"C:\Users\konra\Desktop\vscode\inzynier\chess_analyzer\data\chesscom\{username}.pgn"
archives_url = f"https://api.chess.com/pub/player/{username}/games/archives"
headers = {'User-Agent': 'Chess_ETL'}
response = requests.get(archives_url, headers=headers)
if response.status_code !=200:
    print('Error fetching archives:', response.status_code)
    exit()
archives = response.json()['archives']
with open(output_file, 'w', encoding='utf-8') as f:
    for archive_url in archives:
        print(f"Downloading: {archive_url}")
        archive_response = requests.get(archive_url, headers=headers)
        if archive_response.status_code == 200:
            data = archive_response.json()
            for i,game in enumerate(data['games'],1):
                stream = io.StringIO(game['pgn'])
                while stream:
                    res = parse_game(stream, 'lichess') 
                    print(res)
            #f.write(archive_response.text)
        else:
            print(f"Error downloading {archive_url}: {archive_response.status_code}")