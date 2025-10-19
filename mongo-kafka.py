import os
import json
from dotenv import load_dotenv
from pymongo import MongoClient
from confluent_kafka import Producer
from bson.json_util import dumps
import time

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "air_quality_raw"

client = MongoClient(MONGO_URI)
db = client["air_quality"]
coll = db["hourly_raw"]

conf = {'bootstrap.servers': KAFKA_BOOTSTRAP}
producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered message to {msg.topic()} [{msg.partition()}]")

def main():
    # Optionally resume from last resume token - for demo we do from now
    with coll.watch(full_document='updateLookup') as stream:
        print("Listening to MongoDB change stream...")
        for change in stream:
            try:
                # change contains operationType: insert/update/replace...
                full = change.get("fullDocument")
                if not full:
                    continue
                # convert BSON to JSON string
                payload = json.loads(dumps(full))  # dumps -> JSON string -> loads -> dict (so it's serializable)
                # Add metadata about the change
                payload["_change_type"] = change.get("operationType")
                payload["_cluster_time"] = str(change.get("_id", {}).get("_data", ""))

                # produce to kafka
                producer.produce(TOPIC, key=f"{payload['location']}::{payload['ts']}", value=json.dumps(payload), callback=delivery_report)
                producer.poll(0)
            except Exception as e:
                print("Error processing change:", e)
                time.sleep(1)

if __name__ == "__main__":
    main()
