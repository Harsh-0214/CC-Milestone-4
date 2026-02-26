import json
import glob
import time
import random
from google.cloud import pubsub_v1
from google.oauth2 import service_account

json_files = glob.glob("voting_logger/*.json")
credentials = service_account.Credentials.from_service_account_file(json_files[0])

publisher  = pubsub_v1.PublisherClient(credentials=credentials)
topic_path = publisher.topic_path("cloud-computing-487003", "smartmeter_input")

for i in range(10):
    # Every 3rd message has a missing field to test the filter
    reading = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "device_id": "meter-001",
        "temperature": round(random.uniform(15.0, 35.0), 2),  # Celsius
        "pressure":    round(random.uniform(90.0, 105.0), 2), # kPa
        "humidity":    round(random.uniform(30.0, 80.0), 2),
    }
    if i % 3 == 0:
        reading["temperature"] = None  # simulate missing data

    publisher.publish(topic_path, json.dumps(reading).encode("utf-8"), function="raw_reading")
    print(f"Sent message {i+1}: {reading}")
    time.sleep(1)

print("Done!")
