# 🐋 Whale Tracker: Real-Time Crypto Streaming Pipeline

A robust, end-to-end data engineering pipeline that ingests live cryptocurrency trades, processes them in real-time to identify high-value "whale" transactions, and stores them in a persistent database.

## 🏗️ Architecture Overview

This project follows a decoupled, microservices architecture orchestrated with Docker Compose.

1. **The Collector (Python/WebSockets):** Connects to the Binance public WebSocket API, ingesting live BTC/USDT trades. It standardizes the JSON payload and POSTs it to the API gateway.
2. **The Gatekeeper API (FastAPI):** Acts as the ingestion layer. It uses Pydantic for strict data contract validation (rejecting malformed data) and asynchronously pushes valid events into the message queue.
3. **The Message Broker (Apache Kafka KRaft):** Acts as the shock absorber, queuing high-throughput trade events safely to prevent downstream bottlenecks.
4. **The Processor (Python/Kafka-Consumer):** Continuously consumes messages from Kafka, applies business logic (calculating total trade value and filtering for trades > $100,000), and loads the structured data into the database.
5. **The Storage Layer (PostgreSQL):** A persistent database that stores the final, cleaned "whale" trades for downstream analytics or dashboarding.

## 🚀 Tech Stack

* **Language:** Python 3.11
* **Ingestion API:** FastAPI, Uvicorn, Pydantic
* **Streaming / Messaging:** Apache Kafka (KRaft mode), `aiokafka`, `kafka-python`
* **Database:** PostgreSQL, `psycopg2`
* **Infrastructure:** Docker, Docker Compose

## 📂 Repository Structure

```text
whale-tracker/
├── docker-compose.yml           # Master orchestrator for all services
├── README.md                    # Project documentation
├── collector/                   # Microservice 1: Fetches live Binance data
│   ├── Dockerfile
│   ├── main.py                  # WebSocket & HTTPX forwarder
│   └── requirements.txt         
├── gatekeeper_api/              # Microservice 2: FastAPI ingestion layer
│   ├── Dockerfile
│   ├── main.py                  # Async Kafka producer & Pydantic models
│   └── requirements.txt         
└── processor/                   # Microservice 3: Consumer & DB Loader
    ├── Dockerfile
    ├── main.py                  # Kafka consumer & PostgreSQL writer
    └── requirements.txt
```

## ⚙️ How to Run Locally

Prerequisites: Docker and Docker Desktop must be installed and running.

1. Clone the repository:

    `git clone <your-repo-url>`

    `cd whale-tracker`

2. Start the cluster: This command builds the Python images and boots up Kafka, PostgreSQL, and all microservices simultaneously.

    `docker-compose up --build`

    (Note: If you are on WSL/Ubuntu, you may need to use sudo docker-compose up --build depending on your permission setup).

3. Watch the data flow:

    You will see logs streaming in your terminal. Once the database and Kafka are healthy, the Collector will start fetching trades, and the Processor will announce when a "Whale" is caught!

## 📊 Verifying the Data

To prove the data is successfully persisting in the database, open a new terminal window and drop into the PostgreSQL container:

`docker-compose exec postgres psql -U postgres -d whales_db`

Run standard SQL queries to analyze the data:

```text
-- View the 5 most recent whale trades
SELECT * FROM whales ORDER BY timestamp DESC LIMIT 5;

-- Count total whales caught
SELECT COUNT(*) FROM whales;

-- Find the single largest trade of the session
SELECT * FROM whales ORDER BY total_value DESC LIMIT 1;
```

Type \\q to exit the database.