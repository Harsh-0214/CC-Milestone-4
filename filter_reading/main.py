import os
import json
import glob
from google.cloud import pubsub_v1
from google.api_core.exceptions import AlreadyExists
from google.oauth2 import service_account

# Load credentials from JSON key file
json_files = glob.glob("*.json")
credentials = service_account.Credentials.from_service_account_file(json_files[0])

# Config from environment variables (set in Kubernetes)
project_id      = os.environ["GCP_PROJECT"]
subscription_id = os.environ["FILTER_SUB_ID"]
topic_name      = os.environ["TOPIC_NAME"]

publisher  = pubsub_v1.PublisherClient(credentials=credentials)
subscriber = pubsub_v1.SubscriberClient(credentials=credentials)
topic_path = publisher.topic_path(project_id, topic_name)

def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    print(f"Received: {data}")

    # Drop the record if ANY field is missing/None
    required = ["timestamp", "device_id", "temperature", "pressure", "humidity"]
    if any(data.get(f) is None for f in required):
        print(f"Dropped (missing field): {data}")
        message.ack()
        return

    # Forward the clean record
    payload = json.dumps(data).encode("utf-8")
    publisher.publish(topic_path, payload, function="filtered_reading")
    print(f"Forwarded clean record")
    message.ack()

def main():
    sub_path = subscriber.subscription_path(project_id, subscription_id)
    try:
        subscriber.create_subscription(request={
            "name":   sub_path,
            "topic":  topic_path,
            "filter": 'attributes.function = "raw_reading"'
        })
        print("Subscription created")
    except AlreadyExists:
        print("Subscription already exists")

    future = subscriber.subscribe(sub_path, callback=callback)
    print("FilterReading listening...")
    future.result()

if __name__ == "__main__":
    main()
