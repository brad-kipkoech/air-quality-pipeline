import os
import requests
import pandas as pd
import datetime as dt
import pytz
from pymongo import MongoClient, UpdateOne
from dotenv import load_dotenv

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
OPEN_METEO_BASE = os.getenv("OPEN_METEO_BASE", "https://air-quality-api.open-meteo.com/v1/air-quality")

# Coordinates
LOCATIONS = {
    "nairobi": {"lat": -1.286389, "lon": 36.817223},
    "mombasa": {"lat": -4.043477, "lon": 39.668206}
}

# hourly parameters mapping to user-friendly keys
PARAMS = {
    "pm2_5": "pm25",
    "pm10": "pm10",
    "ozone": "o3",
    "carbon_monoxide": "co",
    "nitrogen_dioxide": "no2",
    "sulphur_dioxide": "so2",
    "uv_index": "uv_index"
}

def build_url(lat, lon, start_iso=None, end_iso=None):
    hourly = ",".join(PARAMS.keys())
    url = f"{OPEN_METEO_BASE}?latitude={lat}&longitude={lon}&hourly={hourly}"
    if start_iso and end_iso:
        url += f"&start={start_iso}&end={end_iso}"
    return url

def fetch(location):
    lat = location["lat"]
    lon = location["lon"]

    # Fetch last 24 hours to be safe (ISO format UTC)
    now = dt.datetime.utcnow().replace(minute=0, second=0, microsecond=0)
    start = (now - dt.timedelta(hours=24)).isoformat() + "Z"
    end = now.isoformat() + "Z"

    url = build_url(lat, lon, start, end)
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    return resp.json()

def transform_and_upsert(mongo_collection, place_name, raw_json):
    # raw_json expected hourly: { "hourly": {"time":[...], "pm2_5":[...], ... } }
    hourly = raw_json.get("hourly", {})
    times = hourly.get("time", [])
    if not times:
        print(f"No hourly data for {place_name}")
        return 0

    ops = []
    for i, t in enumerate(times):
        # parse timestamp to UTC
        ts = pd.to_datetime(t).to_pydatetime()
        doc = {
            "location": place_name,
            "ts": ts,
            "source": "open-meteo",
            "updated_at": dt.datetime.utcnow()
        }
        # map metrics
        for k_api, nice_key in PARAMS.items():
            arr = hourly.get(k_api, [])
            if i < len(arr):
                val = arr[i]
                # Open-Meteo may use None/NaN; coerce to None
                doc[nice_key] = None if pd.isna(val) else float(val)
            else:
                doc[nice_key] = None

        # upsert by location+ts
        ops.append(
            UpdateOne(
                {"location": place_name, "ts": ts},
                {"$set": doc},
                upsert=True
            )
        )

    if ops:
        res = mongo_collection.bulk_write(ops, ordered=False)
        return res.upserted_count + res.modified_count if hasattr(res, 'modified_count') else len(ops)
    return 0

def main():
    client = MongoClient(MONGO_URI)
    db = client["air_quality"]
    coll = db["hourly_raw"]

    total = 0
    for place, coords in LOCATIONS.items():
        try:
            raw = fetch(coords)
            n = transform_and_upsert(coll, place, raw)
            print(f"[{dt.datetime.utcnow().isoformat()}] Upserted {n} docs for {place}")
            total += n
        except Exception as e:
            print(f"Error fetching for {place}: {e}")
    client.close()
    return total

if __name__ == "__main__":
    main()
