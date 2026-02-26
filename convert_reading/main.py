import os
import json
import glob
from google.cloud import pubsub_v1
from google.api_core.exceptions import AlreadyExists
from google.oauth2 import service_account

# Load credentials
json_files = glob.glob("*.json")
credentials = service_account.Credentials.from_service_account_file(json_files[0])

# Config from environment variables
project_id      = os.environ["GCP_PROJECT"]
subscription_id = os.environ["CONVERT_SUB_ID"]
topic_name      = os.environ["TOPIC_NAME"]

publisher  = pubsub_v1.PublisherClient(credentials=credentials)
subscriber = pubsub_v1.SubscriberClient(credentials=credentials)
topic_path = publisher.topic_path(project_id, topic_name)

def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    print(f"Received: {data}")

    # Convert units
    data["pressure"]    = round(float(data["pressure"]) / 6.895, 4)    # kPa -> psi
    data["temperature"] = round(float(data["temperature"]) * 1.8 + 32, 4)  # C -> F

    print(f"Converted: {data}")

    # Forward converted record
    payload = json.dumps(data).encode("utf-8")
    publisher.publish(topic_path, payload, function="converted_reading")
    message.ack()

def main():
    sub_path = subscriber.subscription_path(project_id, subscription_id)
    try:
        subscriber.create_subscription(request={
            "name":   sub_path,
            "topic":  topic_path,
            "filter": 'attributes.function = "filtered_reading"'
        })
        print("Subscription created")
    except AlreadyExists:
        print("Subscription already exists")

    future = subscriber.subscribe(sub_path, callback=callback)
    print("ConvertReading listening...")
    future.result()

if __name__ == "__main__":
    main()
