# AgileDART Edge Simulation on Google Cloud

This project simulates the **agileDART** framework at the Edge using a P2P network (Kademlia DHT) for local processing and Google Cloud (Pub/Sub, Dataflow, Bigtable, Cloud Monitoring) for anomaly offloading and observability.

## Architecture

1. **Edge Nodes (Docker):** 3 nodes simulating a distributed P2P edge environment. They compute a Health Score for retail transactions.
2. **Transaction Injector:** Simulates a POS system sending high-frequency transaction data to the edge nodes, occasionally injecting anomalies.
3. **Google Cloud Integration:**
   - **Cloud Monitoring:** Receives low-latency processing metrics from edge nodes.
   - **Pub/Sub:** Edge nodes publish anomalies (Health Score < 0.5) to a topic.
   - **Dataflow (Apache Beam):** A streaming pipeline reads from Pub/Sub and writes to Bigtable.
   - **Bigtable:** Stores anomalous transaction logs for low-latency querying and downstream AI/ML training.

## Local Testing (Simulation Mode)

If you don't have GCP credentials exported, the edge nodes will run in simulation mode. They will process transactions locally and log anomalies to stdout instead of Pub/Sub.

1. **Start the Edge Nodes:**

   ```bash
   docker-compose up --build
   ```

2. **Inject Transactions:**
   Open a new terminal and run:

   ```bash
   python transaction_injector.py
   ```

## Google Cloud Setup (End-to-End Test)

To run the full simulation with Google Cloud:

### 1. Set up GCP Infrastructure

```bash
export PROJECT_ID="your-project-id"

# 1. Create Pub/Sub Topic & Subscription
gcloud pubsub topics create agiledart-anomalies
gcloud pubsub subscriptions create agiledart-anomalies-sub --topic=agiledart-anomalies

# 2. Create Bigtable Instance & Table
gcloud bigtable instances create agiledart-instance \
    --cluster=agiledart-cluster --cluster-zone=us-central1-a \
    --display-name="AgileDART Anomalies" \
    --instance-type=DEVELOPMENT
gcloud bigtable instances tables create agiledart-table --instance=agiledart-instance
gcloud bigtable instances tables column-families create anomaly_data --table=agiledart-table --instance=agiledart-instance
```

### 2. Configure Edge Nodes

Provide your GCP credentials to the edge nodes. Open `docker-compose.yml`, uncomment the `volumes` and `environment` lines for `GOOGLE_APPLICATION_CREDENTIALS`, and ensure your `credentials.json` is in the project root.
Update `GCP_PROJECT_ID` inside `docker-compose.yml` or `edge_node.py` if needed.

```bash
docker-compose up --build
```

### 3. Start Dataflow Pipeline

Run the Apache Beam pipeline locally using the `DirectRunner`:

```bash
python dataflow_pipeline.py \
    --input_subscription projects/$PROJECT_ID/subscriptions/agiledart-anomalies-sub \
    --bt_instance agiledart-instance \
    --bt_table agiledart-table \
    --bt_project $PROJECT_ID \
    --streaming
```

### 4. Inject Transactions

Run the injector again. Anomalies will now trigger the full pipeline to Bigtable!

```bash
python transaction_injector.py
```
