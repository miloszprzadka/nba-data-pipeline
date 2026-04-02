import json
import logging
import pytz
import time
from kafka import KafkaProducer 
from nba_api.stats.endpoints import scoreboardv2, boxscoretraditionalv3 
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

HEADERS = {
    "Host": "stats.nba.com",
    "Connection": "keep-alive",
    "Accept": "application/json, text/plain, */*",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Referer": "https://www.nba.com/",
    "x-nba-stats-origin": "stats",
    "x-nba-stats-token": "true"
}

nba_tz = pytz.timezone('US/Eastern')
nba_now = datetime.now(nba_tz)

def fetch_and_publish_scores():
    producer = KafkaProducer(
        bootstrap_servers = 'kafka:9092',
        value_serializer = lambda v: json.dumps(v).encode('utf-8'),
        api_version=(2, 6, 0)
    )
    
    TOPIC_GAMES = 'nba_live_scores'
    TOPIC_PLAYERS = 'nba_player_stats'

    fetch_date = (nba_now - timedelta(days=5)).strftime('%Y-%m-%d')
    
    try:
        logger.info(f"Fetching games for date {fetch_date}...")
        board = scoreboardv2.ScoreboardV2(game_date=fetch_date, headers=HEADERS, timeout=60)
        
        result_sets = board.get_dict()['resultSets']
        games_data = result_sets[1]['rowSet']
        headers = result_sets[1]['headers']
        games = [dict(zip(headers, game)) for game in games_data]

        if not games:
            logger.info(f"No games found for {fetch_date}")
            return

        processed_game_ids = set()

        for game in games:
            game_id = game.get('GAME_ID')
            
            if game_id not in processed_game_ids:
                logger.info(f"Fetching player stats for Game ID: {game_id}")
                box = boxscoretraditionalv3.BoxScoreTraditionalV3(game_id=game_id, headers=HEADERS)
                box_dict = box.get_dict()

                box_data = box_dict.get('boxScoreTraditional', {})

                
                for team_key in ['homeTeam', 'awayTeam']:
                    team_info = box_data.get(team_key, {})
                    players = team_info.get('players', [])
                    
                    for p in players:
                        p['gameId'] = game_id
                        producer.send(TOPIC_PLAYERS, p)
                
                processed_game_ids.add(game_id)
                time.sleep(2)

            producer.send(TOPIC_GAMES, game)
            logger.info(f"Sent Game data for {game.get('TEAM_ABBREVIATION')} in game {game_id}")
            time.sleep(1) 

        producer.flush()
        logger.info("All messages successfully published to Kafka!")

    except Exception as e:
        logger.error(f"Error: {e}")

if __name__ == "__main__":
    fetch_and_publish_scores()