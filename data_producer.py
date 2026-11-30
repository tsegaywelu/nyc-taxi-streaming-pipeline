#%%
# Some parts of the file may need to be modified to suit your environment
from confluent_kafka import Producer
import sys
import pyarrow.parquet as pq
import time
import pandas as pd

# set the topic name
topic_name = "nyc_taxicab_data"
conf = {
    'bootstrap.servers': 'localhost:9092',
    'message.timeout.ms': 10000,
}

# create a Kafka producer instance
producer = Producer(conf)

# Check if the producer is connected to Kafka
try:
    metadata = producer.list_topics(timeout=10)
    if not metadata.brokers:
        raise RuntimeError("No Kafka brokers returned in metadata")
except Exception as exc:
    sys.exit(f"Kafka is not reachable on localhost:9092. Check the port forward: {exc}")
print(metadata.topics)
print("-----------------------------")

# load the Parquet dataset
trips = pq.read_table('yellow_tripdata_2022-03.parquet')
trips = trips.to_pandas()

trips = trips[['tpep_pickup_datetime', 'tpep_dropoff_datetime', 'PULocationID', 'DOLocationID', 'trip_distance', 'fare_amount']]

        # Filter out trips that are not in bronx
bronx = [3, 18, 20, 31, 32, 46, 47, 51, 58, 59, 60, 69, 78, 81, 94, 119, 126, 136, 147, 159, 167, 168, 169, 174, 182, 183, 184, 185, 199, 200, 208, 212, 213, 220, 235, 240, 241, 242, 247, 248, 250, 254, 259]
trips = trips[trips.iloc[:, 2].isin(bronx) & trips.iloc[:, 3].isin(bronx)]
trips = trips[trips['trip_distance'] > 0.1]
trips = trips[trips['fare_amount'] > 2.5]
trips['tpep_pickup_datetime'] = pd.to_datetime(trips['tpep_pickup_datetime'], format='%Y-%m-%d %H:%M:%S')
trips['tpep_dropoff_datetime'] = pd.to_datetime(trips['tpep_dropoff_datetime'], format='%Y-%m-%d %H:%M:%S')


print(trips.shape[0])
#%%
counter = 0
# iterate over each row in the table and send it to Kafka
for index, row in trips.iterrows():
    counter += 1

    # select a subset of columns
    row = row[['trip_distance', 'PULocationID', 'DOLocationID', 'fare_amount']]

    # convert the row to a JSON string
    row = row.to_json()
    
    # encode the row as bytes
    message = str(row).encode('utf-8')

    # A message counts as sent only when its delivery callback confirms it.
    delivery = []
    try:
        producer.produce(topic_name, value=message, on_delivery=lambda err, _: delivery.append(err))
        pending = producer.flush(timeout=12)
    except Exception as exc:
        sys.exit(f"Kafka send failed at row {counter}: {exc}")
    if pending or not delivery:
        sys.exit(f"Kafka delivery did not finish at row {counter}.")
    if delivery[0] is not None:
        sys.exit(f"Kafka rejected row {counter}: {delivery[0]}")

    # print
    print(counter)
    print("Message sent to Kafka: {}".format(message))


    time.sleep(0.25)

# close the producer connection
print('all done')

