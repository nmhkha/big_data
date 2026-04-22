import json
import random
import time
import os
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC",  "raw-posts")
MSGS_PER_SEC = int(os.getenv("MSGS_PER_SECOND", "50"))

POSITIVE = [
    "I love this product it is absolutely amazing",
    "Excellent quality very happy with my purchase",
    "Great experience highly recommend to everyone",
    "Fantastic service and outstanding performance",
    "Best product ever absolutely love it so much",
    "Perfect quality and super fast delivery today",
    "Wonderful experience will definitely buy again",
    "Amazing product exceeded all my expectations",
    "Very satisfied great value for the money spent",
    "Outstanding quality really happy with this one",
    "This works perfectly and I am so impressed",
    "Brilliant result could not be happier today",
]

NEGATIVE = [
    "This is terrible worst product I have ever bought",
    "Very disappointed poor quality and bad service",
    "Horrible experience complete waste of money",
    "Awful product broke after one day of using it",
    "Worst purchase ever totally not recommended",
    "Very bad quality extremely disappointed overall",
    "Terrible service never buying from here again",
    "Disgusting product arrived damaged and broken",
    "Complete garbage stopped working immediately",
    "Dreadful quality absolute waste of my money",
    "Do not buy this product it is complete junk",
    "Pathetic quality and useless customer support",
]

NEUTRAL = [
    "The product arrived on time as expected today",
    "It works as described in the product listing",
    "Average quality neither good nor bad overall",
    "Package was delivered yesterday in the morning",
    "Product is okay nothing special about it",
    "Standard quality product does what it should",
    "Received the item matches the description given",
    "Product functions normally as per specification",
    "Delivery was on schedule and packaging was fine",
    "Item is acceptable meets basic requirements",
    "Normal product works as expected nothing more",
    "Decent product average in all aspects overall",
]

SOURCES = ["twitter", "reddit", "facebook"]

def make_message(msg_id: int) -> dict:
    label = random.choices(
        ["positive", "negative", "neutral"],
        weights=[0.45, 0.35, 0.20]
    )[0]

    pool = {"positive": POSITIVE, "negative": NEGATIVE, "neutral": NEUTRAL}[label]

    return {
        "id":        msg_id,
        "text":      random.choice(pool),
        "source":    random.choice(SOURCES),
        "timestamp": datetime.utcnow().isoformat(),
        "true_label": label,   # dùng để verify accuracy khi demo
    }

def main():
    print(f"Connecting to Kafka at {KAFKA_BROKER} ...")

    # Retry loop — Kafka có thể chưa ready khi container start
    producer = None
    for attempt in range(10):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
            )
            print("Connected to Kafka!")
            break
        except Exception as e:
            print(f"Attempt {attempt+1}/10 failed: {e}. Retrying in 5s...")
            time.sleep(5)

    if producer is None:
        raise RuntimeError("Could not connect to Kafka after 10 attempts")

    msg_id    = 0
    interval  = 1.0 / MSGS_PER_SEC
    batch_log = 500   # log mỗi 500 messages

    print(f"Producing {MSGS_PER_SEC} messages/sec to topic '{KAFKA_TOPIC}' ...")

    while True:
        msg = make_message(msg_id)
        producer.send(KAFKA_TOPIC, value=msg)

        if msg_id % batch_log == 0:
            print(f"[{datetime.utcnow().strftime('%H:%M:%S')}] "
                  f"Sent {msg_id} messages | "
                  f"Last: {msg['true_label']:8s} | {msg['text'][:50]}")

        msg_id += 1
        time.sleep(interval)

if __name__ == "__main__":
    main()