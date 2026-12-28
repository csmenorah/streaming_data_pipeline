import json  # Serialize Python event dictionaries into JSON strings
import time  # Pause between iterations to throttle event generation rate
import random  # Generate random values and simulate occasional malformed data
import os  # Read configuration values from environment variables
from datetime import datetime, timezone  # Create UTC timestamps for each event
from kafka import KafkaProducer  # Kafka client for publishing messages to a topic
from faker import Faker  # Generate realistic synthetic data (used for UUIDs)
from dotenv import load_dotenv  # Load environment variables from a .env file

# Load environment variables from a local .env file (if present) into os.environ
load_dotenv()

# Initialize Faker instance for generating unique synthetic values
fake = Faker()

# Read Kafka broker address and target topic from environment, with local defaults
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "ecom_events")

# Create a Kafka producer that serializes string keys and JSON dict values to UTF-8 bytes
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Valid e-commerce user actions that can be randomly assigned to generated events
EVENT_TYPES = ["page_view", "add_to_cart", "purchase", "checkout_error"]

def generate_event():
    """Build a single synthetic e-commerce event dictionary."""
    # Inject 5% malformed/corrupted data to test downstream data-quality checks / Dead Letter Queue
    is_corrupted = random.random() < 0.05
    
    # Construct the event payload with synthetic identifiers, metrics, and UTC timestamp
    event = {
        "event_id": fake.uuid4(),  # Globally unique identifier for this event
        "user_id": f"usr_{random.randint(1000, 9999)}",  # Simulated customer ID
        "event_type": random.choice(EVENT_TYPES),  # Randomly selected user action
        # Random transaction value ($5–$500), or an invalid negative amount when corrupted
        "amount": round(random.uniform(5.0, 500.0), 2) if not is_corrupted else -999.0,
        "device_type": random.choice(["iOS", "Android", "Desktop"]),  # Simulated client device
        "timestamp": datetime.now(timezone.utc).isoformat()  # Current UTC time in ISO-8601 format
    }
    
    # For corrupted records, nullify event_type to intentionally violate the expected schema
    if is_corrupted:
        event["event_type"] = None  # Intentionally violate schema
        
    return event

def start_producing(events_per_second: int = 2):
    """Continuously generate and publish events to Kafka at the configured rate."""
    print(f"🚀 Producer active. Sending streaming events to '{TOPIC_NAME}'...")
    try:
        # Run indefinitely until interrupted by the user (Ctrl+C)
        while True:
            # Generate a new synthetic event dictionary
            event = generate_event()
            # Publish the event keyed by user_id and wait for broker acknowledgment so rejections surface immediately
            producer.send(TOPIC_NAME, key=event["user_id"], value=event).get(timeout=10)
            # Log a concise summary of the emitted event to the console
            print(f"[PRODUCED] {event['event_id']} | Type: {event['event_type']} | Amt: ${event['amount']}")
            # Sleep between sends to maintain roughly `events_per_second` throughput
            time.sleep(1 / events_per_second)
    except KeyboardInterrupt:
        # Handle Ctrl+C gracefully by flushing buffered messages and closing broker connections
        print("\nStopping event producer...")
        producer.close()

# Start producing events only when this script is executed directly (not imported as a module)
if __name__ == "__main__":
    start_producing()