air-quality-pipeline/
├── docker-compose.yml
├── .env
├── fetch.py
├── mongo-kafka.py
├── kafka-cassandra.py
└── README.md

# Air Quality Data Pipeline

An end-to-end **real-time data pipeline** that fetches live air quality data from APIs, stores it in MongoDB, streams updates via **Kafka**, and loads processed data into **Cassandra** for scalable analytics.

## Overview

This project demonstrates a modern **data engineering pipeline** using open-source tools:

**Python + Fetch Script** - Fetches air quality data from Open-Meteo API |
**MongoDB** - Stores raw fetched data
**Kafka** - Streams new data events between MongoDB and consumers
**Cassandra** - Stores cleaned and structured data for analytics
**Docker Compose** - Manages all services and networking

## Architecture

| Open-Meteo(api JSON) | ---> | MongoDB(storage) | ---> | Kafka(streaming) | ---> | Cassandra(analytics)|

fetch.py mongo-kafka.py kafka-cassandra.py

## Tech Stack

- **Python 3.12**
- **MongoDB 7**
- **Apache Kafka**
- **Apache Cassandra 4.1**
- **Docker & Docker Compose**
- **confluent-kafka** (Kafka client)
- **cassandra-driver** (for Cassandra)
- **python-dotenv**, **dateutil**

## Setup Instructions

### 1️ Clone the repository

```bash
git clone https://github.com/brad-kipkoech/air-quality-pipeline.git
cd air-quality-pipeline

# create .env file

KAFKA_BOOTSTRAP_SERVERS=kafka:9092
CASSANDRA_HOST=cassandra
MONGO_URI=mongodb://mongo:27017

# start all services

docker-compose up -d

# pipeline scripts

1. fetch air quality data

   python3 fetch.py

2. mongodb -> kafka streams

    docker exec -it air_quality_app python mongo-kafka.py

3. kafka -> cassandra loader

    docker exec -it air_quality_app python kafka-cassandra.py

# verifying the data
 1. check kafka topics

    docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

2. query cassandra

    docker exec -it cassandra cqlsh
    USE airquality;
    SELECT location, ts, pm25, o3, co FROM hourly_measurements LIMIT 5;
```
