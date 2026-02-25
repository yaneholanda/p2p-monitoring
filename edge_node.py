import os
import sys
import json
import logging
import asyncio
from aiohttp import web
from kademlia.network import Server
from google.cloud import pubsub_v1
from google.cloud import monitoring_v3
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("EdgeNode")

# Environment configs
NODE_PORT = int(os.getenv("NODE_PORT", "8468"))
HTTP_PORT = int(os.getenv("HTTP_PORT", "8080"))
IS_BOOTSTRAP = os.getenv("IS_BOOTSTRAP_NODE", "false").lower() == "true"
BOOTSTRAP_IP = os.getenv("BOOTSTRAP_IP", "127.0.0.1")
BOOTSTRAP_PORT = int(os.getenv("BOOTSTRAP_PORT", "8468"))

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "your-gcp-project-id")
PUBSUB_TOPIC = os.getenv("PUBSUB_TOPIC", "agiledart-anomalies")

# GCP Clients (only initialize if credentials exist or we're on GCP)
try:
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(GCP_PROJECT_ID, PUBSUB_TOPIC)
    metrics_client = monitoring_v3.MetricServiceClient()
    project_name = f"projects/{GCP_PROJECT_ID}"
    HAS_GCP_CREDS = True
except Exception as e:
    logger.warning(f"Could not initialize GCP clients: {e}. Running in local-only mode.")
    HAS_GCP_CREDS = False

node = Server()

def calculate_health_score(transaction: dict) -> float:
    """
    Simulated local processing for AgileDART Health Score.
    Normally this would be a complex model (e.g., standard deviation over local timeline).
    For simulation, we flag amounts > 500 or specific item categories as anomalies.
    Returns score 0.0 - 1.0. Lower is more anomalous.
    """
    amount = transaction.get("amount", 0.0)
    if amount > 1000:
        return 0.1 # Severe anomaly
    elif amount > 500:
        return 0.4 # Moderate anomaly
    
    # Check DHT for recent global spikes (simulated logic)
    # The actual AgileDART framework would query the DHT for historical stats here
    
    return 0.9 # Healthy

async def process_transaction(request):
    try:
        data = await request.json()
        logger.info(f"Received transaction: {data['tx_id']}")
        
        start_time = time.time()
        
        # 1. Process locally (Calculate Health Score)
        health_score = calculate_health_score(data)
        data['health_score'] = health_score
        
        # 2. Store locally in DHT
        await node.set(data['tx_id'], json.dumps(data))
        
        processing_latency_ms = (time.time() - start_time) * 1000
        
        # 3. Offload Anomaly to Cloud
        if health_score < 0.5:
            logger.warning(f"Anomaly detected! Score: {health_score}. Transmitting to cloud...")
            if HAS_GCP_CREDS:
                publish_to_cloud(data)
            else:
                logger.info(f"[SIMULATED CLOUD PUBLISH] {json.dumps(data)}")
                
        # 4. Observability (Send custom metric to Cloud Monitoring)
        if HAS_GCP_CREDS:
            report_metrics(processing_latency_ms)
            
        return web.json_response({
            "status": "processed",
            "tx_id": data['tx_id'],
            "health_score": health_score,
            "latency_ms": round(processing_latency_ms, 2)
        })
    except Exception as e:
        logger.error(f"Error processing transaction: {e}")
        return web.json_response({"error": str(e)}, status=500)

def publish_to_cloud(transaction_data):
    data_str = json.dumps(transaction_data).encode("utf-8")
    future = publisher.publish(topic_path, data_str)
    # Wait for the publish to complete
    message_id = future.result()
    logger.info(f"Published anomaly to Pub/Sub (Topic: {PUBSUB_TOPIC}, MSG_ID: {message_id})")

def report_metrics(latency_ms):
    try:
        series = monitoring_v3.TimeSeries()
        series.metric.type = "custom.googleapis.com/agiledart/edge/processing_latency"
        series.resource.type = "global"
        point = series.points.add()
        point.value.double_value = latency_ms
        now = time.time()
        point.interval.end_time.seconds = int(now)
        point.interval.end_time.nanos = int((now - point.interval.end_time.seconds) * 10**9)
        metrics_client.create_time_series(name=project_name, time_series=[series])
    except Exception as e:
        logger.debug(f"Failed to send metrics: {e}")

async def start_kademlia():
    await node.listen(NODE_PORT)
    if not IS_BOOTSTRAP:
        logger.info(f"Bootstrapping to {BOOTSTRAP_IP}:{BOOTSTRAP_PORT}")
        try:
            await node.bootstrap([(BOOTSTRAP_IP, BOOTSTRAP_PORT)])
        except Exception as e:
            logger.error(f"Failed to bootstrap: {e}")
    else:
        logger.info(f"Running as bootstrap node on port {NODE_PORT}")

async def main():
    # Start Kademlia background task
    asyncio.create_task(start_kademlia())
    
    # Start HTTP server
    app = web.Application()
    app.add_routes([web.post('/transaction', process_transaction)])
    
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '0.0.0.0', HTTP_PORT)
    logger.info(f"Starting HTTP server on port {HTTP_PORT}")
    await site.start()
    
    # Keep running forever
    while True:
        await asyncio.sleep(3600)

if __name__ == "__main__":
    asyncio.run(main())
