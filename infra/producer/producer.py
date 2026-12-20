"""Producteur Binance → Kafka.

Se connecte au WebSocket de marché Binance (bougies d'une minute), publie chaque
message tel quel dans le topic Kafka, avec le symbole comme clé, et se reconnecte
automatiquement en cas de coupure.
"""
import json
import logging
import time

import websocket
from confluent_kafka import Producer

SYMBOLS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"]
TOPIC = "crypto-klines"
URL = "wss://data-stream.binance.vision/stream?streams=" + "/".join(
    f"{s}@kline_1m" for s in SYMBOLS
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
producer = Producer({
    "bootstrap.servers": "localhost:9092",   # écoute interne, sur la VM uniquement
    "acks": "all",
    "enable.idempotence": True,              # pas de doublon côté Kafka
})


def on_message(ws, message):
    data = json.loads(message)["data"]
    symbol = data["s"]
    producer.produce(TOPIC, key=symbol, value=json.dumps(data))
    producer.poll(0)
    if data["k"]["x"]:  # bougie fermée
        logging.info(f"{symbol} closed candle, close={data['k']['c']}")


def on_error(ws, error):
    logging.error(error)


while True:
    ws = websocket.WebSocketApp(URL, on_message=on_message, on_error=on_error)
    ws.run_forever(ping_interval=60, ping_timeout=10)
    producer.flush()
    logging.warning("Disconnected, reconnecting in 5s")
    time.sleep(5)
