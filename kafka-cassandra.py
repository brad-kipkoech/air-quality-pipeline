import os
import json
from dotenv import load_dotenv
from confluent_kafka import Consumer
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from datetime import datetime
import dateutil.parser

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "air_quality_raw"
GROUP_ID = "airquality_cassandra_loader"

CASS_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASS_KEYSPACE = "airquality"

consumer_conf = {
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': GROUP_ID,
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(consumer_conf)
consumer.subscribe([TOPIC])

cluster = Cluster([CASS_HOST])
session = cluster.connect()

# make sure keyspace exists
session.execute(f"""
CREATE KEYSPACE IF NOT EXISTS {CASS_KEYSPACE}
WITH replication = {{'class':'SimpleStrategy', 'replication_factor': '1'}};
""")
session.set_keyspace(CASS_KEYSPACE)

# create table if not exists
session.execute("""
CREATE TABLE IF NOT EXISTS hourly_measurements (
  location text,
  ts timestamp,
  pm25 double,
  pm10 double,
  o3 double,
  co double,
  no2 double,
  so2 double,
  uv_index double,
  source text,
  updated_at timestamp,
  PRIMARY KEY ((location), ts)
) WITH CLUSTERING ORDER BY (ts DESC);
""")

insert_cql = session.prepare("""
INSERT INTO hourly_measurements (location, ts, pm25, pm10, o3, co, no2, so2, uv_index, source, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""")

def parse_ts(value):
    """Handle various timestamp formats (ISO string, dict with $date, or datetime)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, dict) and "$date" in value:
        value = value["$date"]
    if isinstance(value, str):
        try:
            return dateutil.parser.isoparse(value)
        except Exception:
            return None
    return None

print("Starting Kafka consumer -> Cassandra loader")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Consumer error:", msg.error())
            continue

        value = msg.value().decode('utf-8')
        payload = json.loads(value)

        # parse timestamps
        ts = parse_ts(payload.get("ts"))
        updated_at = parse_ts(payload.get("updated_at"))

        if not ts:
            print("Skipping record with invalid timestamp:", payload)
            continue

        # extract other fields
        loc = payload.get("location")
        pm25 = payload.get("pm25")
        pm10 = payload.get("pm10")
        o3 = payload.get("o3")
        co = payload.get("co")
        no2 = payload.get("no2")
        so2 = payload.get("so2")
        uv = payload.get("uv_index")
        source = payload.get("source", "open-meteo")

        # insert into Cassandra
        session.execute(insert_cql, (loc, ts, pm25, pm10, o3, co, no2, so2, uv, source, updated_at))
        print(f"✅ Inserted into Cassandra: {loc} @ {ts}")

except KeyboardInterrupt:
    print("Stopped by user.")

finally:
    consumer.close()
    session.shutdown()
    cluster.shutdown()
