import asyncio
import json
import websockets
import httpx

# The public Binance WebSocket URL for live BTC/USDT trades
BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@trade"

# API endpoint
ENDPOINT_URL = "http://api:8000/ingest" 

async def fetch_and_forward():
    print("Connecting to Binance WebSocket...")
    
    # Open the WebSocket connection
    async with websockets.connect(BINANCE_WS_URL) as websocket:
        print("Connected! Listening for live trades...\n")
        
        # Async HTTP session to forward the data
        async with httpx.AsyncClient() as client:
            while True:
                try:
                    # Catch the live JSON payload from Binance
                    message = await websocket.recv()
                    raw_data = json.loads(message)
                    
                    # Extract only the relevant fields
                    # Binance keys: 's'=symbol, 'p'=price, 'q'=quantity, 'E'=event time
                    trade_data = {
                        "symbol": raw_data.get("s"),
                        "price": float(raw_data.get("p")),
                        "quantity": float(raw_data.get("q")),
                        "timestamp": raw_data.get("E")
                    }
                    
                    # Calculate total value to see if we are close to a "whale"
                    total_value = trade_data["price"] * trade_data["quantity"]
                    
                    print(f"Trade: {trade_data['quantity']:>8.4f} BTC at ${trade_data['price']:.2f} | Total: ${total_value:,.2f}")
                    
                    # 3. Forward to API
                    response = await client.post(ENDPOINT_URL, json=trade_data)
                    if response.status_code != 200:
                        print(f"Failed to forward: {response.status_code}")
                        
                except Exception as e:
                    print(f"Stream error: {e}")
                    await asyncio.sleep(1) # Pause briefly before continuing on error

if __name__ == "__main__":
    # Run the asynchronous loop
    try:
        asyncio.run(fetch_and_forward())
    except KeyboardInterrupt:
        print("\nDisconnected.")