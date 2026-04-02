import os
import logging
import json
import time
from dotenv import load_dotenv
from kafka import KafkaConsumer, TopicPartition
from neo4j import GraphDatabase

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Pobieranie konfiguracji
NEO4J_URI = os.getenv("NEO4J_URI")
NEO4J_USER = os.getenv("NEO4J_USER")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

class NBADataConsumer:
    def __init__(self):
        logger.info(f"Initializing a consumer. Servers: {KAFKA_SERVERS}")
        
        try:
            self.consumer = KafkaConsumer(
                bootstrap_servers=[str(KAFKA_SERVERS).strip()],
                group_id='nba-analytics-production-group',
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                enable_auto_commit=True,
                auto_offset_reset='earliest',
                api_version=(2, 5, 0)
            )
            
            self.driver = GraphDatabase.driver(
                NEO4J_URI, 
                auth=(NEO4J_USER, NEO4J_PASSWORD)
            )
            logger.info("Connected with Neo4j.")
        except Exception as e:
            logger.error(f"Connection error: {e}")
            raise

    def close(self):
        if hasattr(self, 'driver'):
            self.driver.close()
        if hasattr(self, 'consumer'):
            self.consumer.close()
        logger.info("Connections closed.")

    def save_player_to_neo4j(self, p):
        stats = p.get('statistics', {})
        with self.driver.session() as session:
            query = """
            MERGE (p:Player {personId: $p_id})
                SET p.firstName = $first, p.familyName = $last, p.position = $pos
            MERGE (g:Game {gameId: $g_id})
            MERGE (p)-[r:PLAYED_IN]->(g)
                SET r.points = $pts, r.assists = $ast, r.rebounds = $reb
            """
            session.run(query, 
                p_id=p.get('personId'), 
                first=p.get('firstName'), 
                last=p.get('familyName'),
                pos=p.get('position'),
                g_id=p.get('gameId'),
                pts=stats.get('points', 0),
                ast=stats.get('assists', 0),
                reb=stats.get('reboundsTotal', 0)
            )

    def save_game_to_neo4j(self, g):
        with self.driver.session() as session:
            query = """
            MERGE (g:Game {gameId: $g_id})
                SET g.date = $date, g.status = $status
            """
            session.run(query,
                g_id=g.get('GAME_ID'),
                date=g.get('GAME_DATE_EST'),
                status=g.get('GAME_STATUS_TEXT')
            )

    def process_messages(self):
        logger.info("Processing messages (manual assignment)...")
        
        tp_stats = TopicPartition('nba_player_stats', 0)
        tp_scores = TopicPartition('nba_live_scores', 0)
        
        self.consumer.assign([tp_stats, tp_scores])
        self.consumer.seek_to_beginning()
        
        logger.info(f"Active partitions: {self.consumer.assignment()}")

        while True:
            raw_msgs = self.consumer.poll(timeout_ms=1000)
            
            if not raw_msgs:
                time.sleep(0.1) 
                continue

            for tp, messages in raw_msgs.items():
                for message in messages:
                    data = message.value
                    topic = message.topic
                    
                    try:
                        if topic == 'nba_player_stats':
                            self.save_player_to_neo4j(data)
                            full_name = f"{data.get('firstName')} {data.get('familyName')}"
                            logger.info(f"Processed player: {full_name}")
                        elif topic == 'nba_live_scores':
                            self.save_game_to_neo4j(data)
                            logger.info(f"Updated Game ID: {data.get('GAME_ID')}")
                    except Exception as e:
                        logger.error(f"Error while saving the data from topic {topic}: {e}")

if __name__ == "__main__":
    nba_consumer = NBADataConsumer()
    try:
        nba_consumer.process_messages()
    except KeyboardInterrupt:
        logger.info("Interrupted by the user. Closing...")
        nba_consumer.close()
    except Exception as e:
        logger.critical(f"Unexpected critical error: {e}")
        nba_consumer.close()