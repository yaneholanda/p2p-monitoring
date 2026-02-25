import requests
import json
import time
import random
import uuid

# The ports mapping for the 3 nodes: 8081, 8082, 8083 based on docker-compose.yml
NODE_URLS = [
    "http://localhost:8081/transaction",
    "http://localhost:8082/transaction",
    "http://localhost:8083/transaction"
]

ITEMS = ["Milk", "Bread", "Eggs", "Laptop", "Coffee", "Apple", "Smart TV"]

def generate_transaction(is_anomaly=False):
    tx_id = str(uuid.uuid4())
    item = random.choice(ITEMS)
    
    if is_anomaly:
        # Intentional anomaly: High value transaction
        amount = round(random.uniform(550.0, 2000.0), 2)
        item = "Luxury Diamond Watch" 
    else:
        # Normal transaction
        amount = round(random.uniform(2.0, 150.0), 2)
        
    return {
        "tx_id": tx_id,
        "item": item,
        "amount": amount,
        "timestamp": time.time(),
        "store_id": f"store-{random.randint(1, 10)}"
    }

def main():
    print("Starting Retail Sales Transaction Injector...")
    print("Press Ctrl+C to stop.")
    
    try:
        while True:
            # 10% chance to inject an anomaly
            is_anomaly = random.random() < 0.10
            transaction = generate_transaction(is_anomaly)
            
            # Send to a random edge node
            target_node = random.choice(NODE_URLS)
            
            try:
                print(f"Sending TX {transaction['tx_id']} (Amount: ${transaction['amount']}) to {target_node}...", end=" ")
                response = requests.post(target_node, json=transaction, timeout=2)
                
                if response.status_code == 200:
                    result = response.json()
                    print(f"[OK] Health Score: {result.get('health_score')}")
                else:
                    print(f"[FAILED] HTTP {response.status_code}")
                    
            except requests.exceptions.RequestException as e:
                print(f"[ERROR] Could not connect to {target_node}")
                
            # Sleep to simulate transaction arrival rate
            time.sleep(random.uniform(0.5, 2.0))
            
    except KeyboardInterrupt:
        print("\nStopping injector.")

if __name__ == "__main__":
    main()
