import requests
import pandas as pd

def get_coordinates(location_name):
    url = f"https://geocoding-api.open-meteo.com/v1/search?name={location_name}&count=1&format=json"
    response = requests.get(url).json()
    if 'results' in response:
        return response['results'][0]['latitude'], response['results'][0]['longitude']
    
    city_only = " ".join(location_name.split(' ')[:-1])
    
    url = f"https://geocoding-api.open-meteo.com/v1/search?name={city_only}&count=1&format=json"
    response = requests.get(url).json()
    if 'results' in response:
        return response['results'][0]['latitude'], response['results'][0]['longitude']
        
    return None, None


def fetch_weather_data(df, online_city=None):
    result_frames = []

    for site in df['Site'].unique():
        if 'chess.com' in site.lower() or 'lichess' in site.lower():
            search_location = online_city
        else:
            search_location = site
   
        lat, lon = get_coordinates(search_location)
        print(lat, lon)
        if search_location is None:
            result_frames.append(df[df['Site'] == site].copy())
            continue
        if lat is None or lon is None:
            result_frames.append(df[df['Site'] == site].copy())
            continue

        site_df = df[df['Site'] == site].copy()
        start_dt = pd.to_datetime(site_df['Date'].min())
        end_dt = pd.to_datetime(site_df['Date'].max())
        
        if 'chess.com' in site.lower() or 'lichess' in site.lower():
            weather_url = f"https://archive-api.open-meteo.com/v1/archive?latitude={lat}&longitude={lon}&start_date={start_dt.strftime('%Y-%m-%d')}&end_date={end_dt.strftime('%Y-%m-%d')}&hourly=temperature_2m,surface_pressure&timezone=UTC"
        else:
            weather_url = f"https://archive-api.open-meteo.com/v1/archive?latitude={lat}&longitude={lon}&start_date={start_dt.strftime('%Y-%m-%d')}&end_date={end_dt.strftime('%Y-%m-%d')}&hourly=temperature_2m,surface_pressure&timezone=auto"
        weather_response = requests.get(weather_url).json()
        weather_df = pd.DataFrame(weather_response['hourly'])
        weather_df['time'] = pd.to_datetime(weather_df['time'])

        def match_weather(row):
            day_weather = weather_df[weather_df['time'].dt.date == pd.to_datetime(row['Date']).date()]

            if 'UTCTime' in row and pd.notna(row['UTCTime']):
                game_time = pd.to_datetime(row['Date'] + ' ' + row['UTCTime'])
                idx = (day_weather['time'] - game_time).abs().idxmin()
                weather_row = day_weather.loc[idx]
            else:
                daytime_window = day_weather[day_weather['time'].dt.hour.between(10, 20)]
                #print(daytime_window)
                weather_row = daytime_window.mean()
                #print(weather_row)
            return pd.Series([round(weather_row['temperature_2m'], 1), round(weather_row['surface_pressure'], 1)])

        site_df[['temperature', 'pressure']] = site_df.apply(match_weather, axis=1)
        result_frames.append(site_df)

    return pd.concat(result_frames).sort_index()