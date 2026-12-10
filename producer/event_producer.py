import json
import time
import random
import os
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker
from dotenv import load_dotenv

load_dotenv()

fake = Faker()
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "ecom_events")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

EVENT_TYPES = ["page_view", "add_to_cart", "purchase", "checkout_error"]

def generate_event():
    # Inject 5% malformed/corrupted data to test Dead Letter Queue downstream
    is_corrupted = random.random() < 0.05
    
    event = {
        "event_id": fake.uuid4(),
        "user_id": f"usr_{random.randint(1000, 9999)}",
        "event_type": random.choice(EVENT_TYPES),
        "amount": round(random.uniform(5.0, 500.0), 2) if not is_corrupted else -999.0,
        "device_type": random.choice(["iOS", "Android", "Desktop"]),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
    
    if is_corrupted:
        event["event_type"] = None  # Intentionally violate schema
        
    return event

def start_producing(events_per_second: int = 2):
    print(f"🚀 Producer active. Sending streaming events to '{TOPIC_NAME}'...")
    try:
        while True:
            event = generate_event()
            producer.send(TOPIC_NAME, value=event)
            print(f"[PRODUCED] {event['event_id']} | Type: {event['event_type']} | Amt: ${event['amount']}")
            time.sleep(1 / events_per_second)
    except KeyboardInterrupt:
        print("\nStopping event producer...")
        producer.close()

if __name__ == "__main__":
    start_producing()