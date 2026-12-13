import json
import os

from azure.eventhub import EventHubProducerClient, EventData
from dotenv import load_dotenv

# Pulling Data Generator Function
from data import generate_uber_ride_confirmation

load_dotenv()
CONNECTION_STRING = os.getenv("CONNECTION_STRING")
EVENT_HUBNAME = os.getenv("EVENT_HUBNAME")




def send_to_event_hub(ride_data=None, batch_size=1):

    if not CONNECTION_STRING or not CONNECTION_STRING.strip():
        print("Error sending data to Event Hub: set CONNECTION_STRING in .env or in the environment.")
        return False

    try:
        event = EventData(json.dumps(ride_data))
        with EventHubProducerClient.from_connection_string(
            CONNECTION_STRING.strip(),
            eventhub_name=(EVENT_HUBNAME or "").strip() or None,
        ) as producer:
            event_batch = producer.create_batch()
            event_batch.add(event)
            producer.send_batch(event_batch)
        return True
        
    except Exception as e:
        print(f"Error sending data to Event Hub: {str(e)}")
        return False



if __name__ == "__main__":
    
    print("=" * 80)
    print("SINGLE RIDE CONFIRMATION")
    print("=" * 80)
    ride = generate_uber_ride_confirmation()
    print(json.dumps(ride, indent=2))

    
    print("\n" + "=" * 80)
    print("SENDING SINGLE RIDE TO EVENT HUB")
    result = send_to_event_hub(ride)
    print(f"Single ride sent to Event Hub: {result}")
    raise SystemExit(0 if result else 1)
