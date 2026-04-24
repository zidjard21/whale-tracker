import json
import time
import psycopg2
from kafka import KafkaConsumer
from psycopg2.extras import execute_values

# ---------------------------------------------------------
# 1. CONFIGURATION
# ---------------------------------------------------------
KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "live_trades"
WHALE_THRESHOLD = 100000  # $100k USD

# Database credentials (to match db in Docker Compose)
DB_CONFIG = {
    "dbname": "whales_db",
    "user": "postgres",
    "password": "password",
    "host": "postgres",
    "port": "5432"
}

# ---------------------------------------------------------
# 2. DATABASE SETUP
# ---------------------------------------------------------
def init_db():
    """Connects to Postgres and creates the whales table if it doesn't exist."""
    print("Connecting to PostgreSQL...")
    # Add a retry loop in case Postgres is still booting up in Docker
    while True:
        try:
            conn = psycopg2.connect(**DB_CONFIG)
            break
        except psycopg2.OperationalError:
            print("Database not ready yet. Retrying in 2 seconds...")
            time.sleep(2)

    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS whales (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(10),
            price DECIMAL(10, 2),
            quantity DECIMAL(15, 6),
            total_value DECIMAL(15, 2),
            timestamp BIGINT
        );
    """)
    conn.commit()
    print("✅ Database initialized and table 'whales' is ready.")
    return conn, cur

# ---------------------------------------------------------
# 3. KAFKA CONSUMER & PROCESSING LOGIC
# ---------------------------------------------------------
def process_stream(conn, cur):
    """Listens to Kafka and filters for whale trades."""
    print(f"Connecting to Kafka broker at {KAFKA_BROKER}...")
    
    # Retry loop for Kafka connection
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_BROKER],
                auto_offset_reset='latest', # Start reading new messages
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            print("✅ Connected to Kafka. Listening for whales...")
            break
        except Exception:
            print("Kafka not ready yet. Retrying in 2 seconds...")
            time.sleep(2)

    # The continuous processing loop
    for message in consumer:
        trade = message.value
        total_value = trade["price"] * trade["quantity"]
        
        # Validate if it is a whale trade
        if total_value >= WHALE_THRESHOLD:
            print(f"🚨 WHALE ALERT! {trade['quantity']:>8.4f} BTC at ${trade['price']:.2f} | Total: ${total_value:,.2f}")
            
            # Insert the whale into the database
            insert_query = """
                INSERT INTO whales (symbol, price, quantity, total_value, timestamp)
                VALUES (%s, %s, %s, %s, %s)
            """
            cur.execute(insert_query, (
                trade["symbol"], 
                trade["price"], 
                trade["quantity"], 
                total_value, 
                trade["timestamp"]
            ))
            conn.commit()

# ---------------------------------------------------------
# 4. MAIN EXECUTION
# ---------------------------------------------------------
if __name__ == "__main__":
    db_conn, db_cursor = init_db()
    try:
        process_stream(db_conn, db_cursor)
    except KeyboardInterrupt:
        print("\n🛑 Shutting down processor...")
    finally:
        db_cursor.close()
        db_conn.close()