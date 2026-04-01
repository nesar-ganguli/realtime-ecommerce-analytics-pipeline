import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "user-events"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

PRODUCTS = [
    {"product_id": "p101", "product_name": "Wireless Mouse", "category": "Accessories", "price_range": (20, 45)},
    {"product_id": "p102", "product_name": "Mechanical Keyboard", "category": "Accessories", "price_range": (70, 140)},
    {"product_id": "p103", "product_name": "Gaming Headset", "category": "Audio", "price_range": (60, 120)},
    {"product_id": "p104", "product_name": "USB-C Hub", "category": "Accessories", "price_range": (30, 80)},
    {"product_id": "p105", "product_name": "4K Monitor", "category": "Displays", "price_range": (220, 450)},
    {"product_id": "p106", "product_name": "Laptop Stand", "category": "Office", "price_range": (25, 60)},
    {"product_id": "p107", "product_name": "Webcam", "category": "Office", "price_range": (50, 130)},
    {"product_id": "p108", "product_name": "Bluetooth Speaker", "category": "Audio", "price_range": (40, 150)},
]

USER_IDS = [f"u{i}" for i in range(1, 21)]
EVENT_TYPES = ["page_view", "add_to_cart", "checkout_start", "purchase"]

producer_weights = [55, 22, 13, 10]

def generate_event():
    product = random.choice(PRODUCTS)
    event_type = random.choices(EVENT_TYPES, weights=producer_weights, k=1)[0]

    price = round(random.uniform(*product["price_range"]), 2)

    event = {
        "event_type": event_type,
        "user_id": random.choice(USER_IDS),
        "product_id": product["product_id"],
        "product_name": product["product_name"],
        "category": product["category"],
        "price": price,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
    return event

def main():
    print("Sending ecommerce events to Kafka...")
    while True:
        event = generate_event()
        producer.send(TOPIC, value=event)
        producer.flush()
        print(f"Sent: {event}")
        time.sleep(1)

if __name__ == "__main__":
    main()
