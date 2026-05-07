import json
import time
import random
import os

# Folder for streaming input
OUTPUT_DIR = "stream_input"
os.makedirs(OUTPUT_DIR, exist_ok=True)

def generate_transaction():
    return {
        "transaction_id": f"TXN{random.randint(10000,99999)}",
        "customer_id": f"C{random.randint(1000,9999)}",
        "merchant_id": f"M{random.randint(100,999)}",
        "type": random.choice(["CASH_IN", "CASH_OUT", "TRANSFER", "PAYMENT"]),
        "amount": round(random.uniform(10, 500000), 2),
        "oldbalanceOrg": round(random.uniform(0, 500000), 2),
        "newbalanceOrig": round(random.uniform(0, 500000), 2),
        "oldbalanceDest": round(random.uniform(0, 500000), 2),
        "newbalanceDest": round(random.uniform(0, 500000), 2)
    }

while True:
    data = generate_transaction()

    file_name = f"{OUTPUT_DIR}/txn_{int(time.time())}.json"

    with open(file_name, "w") as f:
        json.dump(data, f)

    print("Written:", file_name)

    time.sleep(2)