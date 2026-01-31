import sys
import json
import time
import random
import argparse
from datetime import datetime
from loguru import logger
from kafka import KafkaProducer, KafkaConsumer
from config import settings
from database import get_connection, init_db

# --- PRODUCER FUNCTION ---
def run_producer():
    producer = KafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    logger.info("Producer started. Sending data...")
    
    try:
        while True:
            data = {
                "transaction_id": random.randint(1000, 9999),
                "amount": round(random.uniform(10.0, 500.0), 2),
                "timestamp": datetime.now().isoformat()
            }
            producer.send(settings.KAFKA_TOPIC, data)
            logger.info(f"Sent: {data}")
            time.sleep(0.4)
    except KeyboardInterrupt:
        logger.warning("Producer stopped.")

# --- CONSUMER FUNCTION ---
def run_consumer():
    init_db()
    consumer = KafkaConsumer(
        settings.KAFKA_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        auto_offset_reset='latest'
    )
    
    logger.info("Consumer started. Waiting for messages...")
    
    cache = []
    last_agg_time = time.time()

    for message in consumer:
        val = message.value
        cache.append(val)
        logger.debug(f"Received: {val['transaction_id']}")

        # Aggregation every 60 seconds
        if time.time() - last_agg_time >= 60:
            count = len(cache)
            total_amount = sum(item['amount'] for item in cache)
            now = datetime.now()

            # Print Stats
            print(f"\n--- STREAMING STATS (Last 60 Seconds) ---")
            print(f"Time: {now.strftime('%H:%M:%S')}")
            print(f"Count: {count} transactions")
            print(f"Total Amount: ${total_amount:.2f}")
            print("---------------------------------------\n")

            # Save to DB
            if count > 0:
                try:
                    conn = get_connection()
                    cur = conn.cursor()
                    cur.execute(
                        f"INSERT INTO {settings.POSTGRES_TABLE} (batch_time, transaction_count, total_amount) VALUES (%s, %s, %s)",
                        (now, count, total_amount)
                    )
                    conn.commit()
                    cur.close()
                    conn.close()
                    logger.success("Batch aggregated and saved to DB.")
                except Exception as e:
                    logger.error(f"Failed to save to DB: {e}")

            # Reset cache
            cache = []
            last_agg_time = time.time()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--produce", action="store_true", help="Run Kafka Producer")
    parser.add_argument("--consume", action="store_true", help="Run Kafka Consumer")
    args = parser.parse_args()

    if args.produce:
        run_producer()
    elif args.consume:
        run_consumer()
    else:
        print("Please use --produce or --consume")