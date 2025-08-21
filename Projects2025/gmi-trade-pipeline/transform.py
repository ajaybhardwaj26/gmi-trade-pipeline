import pandas as pd
import boto3
import io, os
from datetime import datetime

from confluent_kafka import Producer
import json
import os

# We used io.BytesIO to handle the binary data stream returned by the S3 get_object method. The response['Body'].read()
# retrieves the file content as bytes, and io.BytesIO converts this into a file-like object that pandas.read_csv can
# process directly. This avoids writing the data to a temporary file on disk, making the operation memory-efficient
# and suitable for streaming data from S3.

# import boto3: Imports the AWS SDK for Python, enabling interaction with AWS services like S3.
# import io: Provides in-memory stream handling (e.g., BytesIO, StringIO) to process data without writing to disk.

#----------CONFIG----------
BUCKET_NAME = "gmi-data-pipeline"
TRADE_KEY = "raw/trades_2025-08-01.csv"
POSITION_KEY = "raw/positions_2025-08-01.csv"
OUTPUT_KEY = f"processed/enriched_trades_{datetime.today().date()}.csv"
# Kafka config from env
KAFKA_BOOTSTRAP_SERVERS = os.environ['KAFKA_BOOTSTRAP_SERVERS']
KAFKA_TOPIC = os.environ['KAFKA_TOPIC']


#---------S3 CLIENT ------
# Creates an S3 client object using boto3, which is used to interact with the S3 bucket (e.g., reading and writing
# objects). This client handles authentication via AWS credentials configured in the environment or AWS CLI.
s = boto3.client("s3")

def read_csv_from_s3(key):
    response = s.get_object(Bucket=BUCKET_NAME, Key=key)
    return pd.read_csv(io.BytesIO(response['Body'].read()))

def write_csv_to_s3(df, key):
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    s.put_object(Bucket=BUCKET_NAME, Key=key, Body=csv_buffer.getvalue())

def transform():
    # 1. Read raw CSVs
    trades_df = read_csv_from_s3(TRADE_KEY)
    positions_df = read_csv_from_s3(POSITION_KEY)


    # 2. Clean data (basic example)
    trades_df.dropna(inplace=True)
    positions_df.dropna(inplace=True)

    trades_df['trade_date'] = pd.to_datetime(trades_df['trade_date'])
    positions_df['position_date'] = pd.to_datetime(positions_df['position_date'])

    # 3. Enrich: join trades with positions
    enriched_df = pd.merge(
        trades_df,
        positions_df,
        on=["account_id", "ticker"],
        how="left",
        suffixes=('', '_position')
    )

    # 4. Save enriched file to processed/
    write_csv_to_s3(enriched_df, OUTPUT_KEY)
    print(f"Enriched trades saved to s3://{BUCKET_NAME}/{OUTPUT_KEY}")


def publish():
    producer = Producer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS
    })

    # Message body to downstream (can include file name, time, etc.)
    message = json.dumps({
        'status': 'file_ready',
        's3_key': output_key,
        'bucket': bucket_name,
        'timestamp': datetime.now().isoformat()
    })

    producer.produce(KAFKA_TOPIC, value=message)
    producer.flush()

