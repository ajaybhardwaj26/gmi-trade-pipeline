"""
This main() should be executed from ECS Fargate task

Flow:
-DB2 sends files to UNIX path
-Python ingestion script (setup as Cron job) runs at 2am to pull the files from UNIX path, copies over to local folder,
then uploads to S3/raw path, finally removes from local folder.
-Once files are placed on S3/raw, it will trigger a Lambda function that starts this ECS Fargate task
-This ECS Fargate task will run the main.py script to process the incoming files at S3/raw, enrich them, and save the
output to S3/processed.
- The ECS task will also send a Kafka message to notify that the processing is complete.
"""

import os
from transform import transform, publish


def main():
    print("Starting ECS pipeline job...")
    transform()
    print("✅ Pipeline completed successfully.")
    # to send Kafka message
    publish()
    print("Kafka notification sent")

if __name__ == "__main__":
    main()
