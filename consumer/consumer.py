import os 
import json

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from dotenv import load_dotenv
from azure.eventhub import EventHubConsumerClient

#settings
load_dotenv()
CONN_STR = os.environ['EVENTHUB_CONN_STR']
HUB = os.environ['EVENTHUB_NAME']
BATCH_SIZE = 25

#connect to Snowflake
snow = snowflake.connector.connect(
    account=os.environ['SNOWFLAKE_ACCOUNT'],
    user=os.environ['SNOWFLAKE_USER'],
    password=os.environ['SNOWFLAKE_PASSWORD'],
    warehouse='WH_LOAN_FRAUD',
    database='LOAN_FRAUD',
    schema='RAW',
)

#events wait in this list until we load them
buffer = []
loaded = 0

#load everything in the buffer into Snowflake

def load_buffer():
    global loaded
    df = pd.DataFrame(buffer)
    df.columns = [c.upper() for c in df.columns]
    write_pandas (snow,df, 'LOAN_EVENTS',schema='RAW')
    loaded += len(df)
    buffer.clear()
    print('loaded', loaded, 'events')

#called once for every event
def on_event(partition_context, event):
    buffer.append(json.loads(event.body_as_str())) #each batch prev wrapped in json string
    if len(buffer) >= BATCH_SIZE: 
        load_buffer()

#start listening
client = EventHubConsumerClient.from_connection_string(
    CONN_STR, consumer_group='$Default', eventhub_name=HUB)
try:
    print('listening, press Ctrl+C to stop')
    client.receive(on_event=on_event, starting_position='-1')
except KeyboardInterrupt:
    print('stopping')
finally:
    #loads what is left, then closes everything
    if len(buffer) > 0:
        load_buffer()
    client.close()
    snow.close()
