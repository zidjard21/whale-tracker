from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from aiokafka import AIOKafkaProducer
import json
import asyncio
from contextlib import asynccontextmanager

# ---------------------------------------------------------
# 1. PYDANTIC DATA MODELS (Validator)
# ---------------------------------------------------------
class TradeData(BaseModel):
    symbol: str
    price: float = Field(..., gt=0, description="The price of the asset") # gt=0 ensures positive price must be positive
    quantity: float = Field(..., gt=0, description="The amount traded") # gt=0 ensures quantity must be positive
    timestamp: int

# ---------------------------------------------------------
# 2. KAFKA PRODUCER SETUP (Delivery Mechanism)
# ---------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "live_trades"

# Global producer variable
producer: AIOKafkaProducer = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    This lifespan context manager handles startup and shutdown events.
    It ensures we connect to Kafka before taking requests, and cleanly
    disconnect when the API shuts down.
    """
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    # Start the Kafka producer
    print("Connecting to Kafka...")
    while True:
        try:
            await producer.start()
            print("✅ Connected to Kafka")
            break
        except Exception:
            print("Kafka not ready yet. Retrying in 2 seconds...")
            await asyncio.sleep(2)
    
    yield # The FastAPI app runs during this yield
    
    # Stop the Kafka producer cleanly on shutdown
    await producer.stop()
    print("🛑 Disconnected from Kafka")

# ---------------------------------------------------------
# 3. FASTAPI APP & ROUTES (Gateway)
# ---------------------------------------------------------
app = FastAPI(title="Whale Tracker Ingestion API", lifespan=lifespan)

@app.post("/ingest")
async def ingest_trade(trade: TradeData):
    """
    Receives JSON payload, automatically validates it against TradeData,
    and asynchronously pushes it to Kafka.
    """
    try:
        # Convert the Pydantic model back to a standard Python dictionary
        trade_dict = trade.model_dump()
        
        # Asynchronously send the data to the Kafka topic
        await producer.send_and_wait(KAFKA_TOPIC, trade_dict)
        
        return {"status": "success", "message": "Trade ingested"}
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to ingest data: {str(e)}")

@app.get("/health")
async def health_check():
    """Simple endpoint to check if the API is running."""
    return {"status": "healthy"}