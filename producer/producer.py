import os
import json
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from dotenv import load_dotenv
from azure.eventhub import EventHubProducerClient, EventData

load_dotenv()

CONN= os.environ['EVENTHUB_CONN_STR']
HUB = os.environ['EVENTHUB_NAME']
EVENTS_PER_SECOND = int(os.getenv('EVENTS_PER_SECOND', 5))
DATA_FILE = os.getenv('DATA_FILE', 'data/loan_sample.csv')

#load the whole sample as a lit of dictionaries 

rows = pd.read_csv(DATA_FILE).to_dict(orient='records')
print('loaded', len(rows), 'rows')

#connected to event hubs
client = EventHubProducerClient.from_connection_string(CONN,eventhub_name=HUB)

#sent the rows in groups and packs each group as a event_batch, 1 group per second
sent = 0

try:

    for start in range(0,len(rows),EVENTS_PER_SECOND):
        group = rows[start:start + EVENTS_PER_SECOND]

        batch = client.create_batch()
        for row in group:
            row['application_id'] = str(uuid.uuid4())
            row['event_time'] = datetime.now(timezone.utc).isoformat()
            batch.add(EventData(json.dumps(row)))
            print(row)
        client.send_batch(batch)
        sent = sent + len(group)
        print('sent',sent)
        time.sleep(1)
    print('replay finished')
except KeyboardInterrupt:
    print('stopped by user after', sent, 'events')
finally:
    # close the connection
    client.close()