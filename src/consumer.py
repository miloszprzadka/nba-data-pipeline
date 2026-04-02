import os
import logging
import json
import time
from dotenv import load_dotenv
from kafka import KafkaConsumer, TopicPartition
from neo4j import GraphDatabase

# Inicjalizacja środowiska i logowania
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
        """Inicjalizuje połączenia z Kafką i Neo4j."""
        logger.info(f"Inicjalizacja konsumenta. Serwery: {KAFKA_SERVERS}")
        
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
            logger.info("Połączenie z Neo4j ustanowione pomyślnie.")
        except Exception as e:
            logger.error(f"Błąd podczas inicjalizacji połączeń: {e}")
            raise

    def close(self):
        """Zamyka aktywne połączenia."""
        if hasattr(self, 'driver'):
            self.driver.close()
        if hasattr(self, 'consumer'):
            self.consumer.close()
        logger.info("Połączenia zostały zamknięte.")

    def save_player_to_neo4j(self, p):
        """Zapisuje statystyki gracza i relację do meczu w grafie."""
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
        """Aktualizuje metadane meczu w bazie danych."""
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
        """Główna pętla przetwarzania wiadomości z Kafki."""
        logger.info("Uruchamianie przetwarzania wiadomości (Tryb: Manual Assignment)...")
        
        # Definicja partycji dla stabilnego odczytu w środowisku lokalnym
        tp_stats = TopicPartition('nba_player_stats', 0)
        tp_scores = TopicPartition('nba_live_scores', 0)
        
        # Ręczne przypisanie partycji eliminuje problemy z rebalansowaniem grup
        self.consumer.assign([tp_stats, tp_scores])
        self.consumer.seek_to_beginning()
        
        logger.info(f"Aktywne partycje: {self.consumer.assignment()}")

        while True:
            # Pobieranie paczki wiadomości (batch)
            raw_msgs = self.consumer.poll(timeout_ms=1000)
            
            if not raw_msgs:
                time.sleep(0.1) # Oszczędność CPU
                continue

            for tp, messages in raw_msgs.items():
                for message in messages:
                    data = message.value
                    topic = message.topic
                    
                    try:
                        if topic == 'nba_player_stats':
                            self.save_player_to_neo4j(data)
                            full_name = f"{data.get('firstName')} {data.get('familyName')}"
                            logger.info(f"Przetworzono gracza: {full_name}")
                        elif topic == 'nba_live_scores':
                            self.save_game_to_neo4j(data)
                            logger.info(f"Zaktualizowano mecz ID: {data.get('GAME_ID')}")
                    except Exception as e:
                        logger.error(f"Błąd zapisu danych z topiku {topic}: {e}")

if __name__ == "__main__":
    nba_consumer = NBADataConsumer()
    try:
        nba_consumer.process_messages()
    except KeyboardInterrupt:
        logger.info("Przerwanie przez użytkownika. Zamykanie...")
        nba_consumer.close()
    except Exception as e:
        logger.critical(f"Nieoczekiwany błąd krytyczny: {e}")
        nba_consumer.close()