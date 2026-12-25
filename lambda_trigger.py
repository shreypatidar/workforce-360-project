import json
import os
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
from botocore.exceptions import ClientError

glue = boto3.client("glue")
ses = boto3.client("ses")

CONFIG_S3_PATH = os.environ["CONFIG_S3_PATH"]
BRONZE_JOB_NAME = os.environ.get("BRONZE_GLUE_JOB", "wf360-bronze-job")
ALLOWED_EXT = tuple(x.strip().lower() for x in os.environ.get("ALLOWED_EXTENSIONS", ".csv,.parquet,.json").split(","))
VALID_DATASETS = {"hrms_employees", "payroll", "attendance", "recruitment", "performance"}


def send_alert(subject, text):
    sender = os.environ.get("SES_SENDER")
    to_list = [x.strip() for x in os.environ.get("SES_RECIPIENTS", "").split(",") if x.strip()]
    if not sender or not to_list:
        return
    try:
        ses.send_email(
            Source=sender,
            Destination={"ToAddresses": to_list},
            Message={"Subject": {"Data": subject}, "Body": {"Text": {"Data": text}}},
        )
    except ClientError as e:
        print("Failed to send SES email:", e)


def get_dataset_from_key(key):
    # expects path like: staging/payroll/file.csv
    parts = key.strip("/").split("/")
    if len(parts) >= 2 and parts[0] == "staging":
        return parts[1]
    return ""


def lambda_handler(event, context):
    started = []
    skipped = []

    for sqs_msg in event.get("Records", []):
        s3_event = json.loads(sqs_msg["body"])

        for rec in s3_event.get("Records", []):
            bucket = rec["s3"]["bucket"]["name"]
            key = unquote_plus(rec["s3"]["object"]["key"])
            size = rec["s3"]["object"].get("size", 0)
            _, ext = os.path.splitext(key.lower())

            if size == 0 or key.endswith("/"):
                skipped.append({"key": key, "reason": "empty file or folder"})
                continue

            if ext not in ALLOWED_EXT:
                msg = f"Wrong file format ({ext}) for s3://{bucket}/{key}"
                print(msg)
                send_alert("Workforce 360 - Invalid File Uploaded", msg)
                skipped.append({"key": key, "reason": "invalid format"})
                continue

            dataset = get_dataset_from_key(key)
            if dataset not in VALID_DATASETS:
                print(f"Skipping unknown dataset folder: {dataset}")
                skipped.append({"key": key, "reason": "unknown dataset"})
                continue

            batch_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            resp = glue.start_job_run(
                JobName=BRONZE_JOB_NAME,
                Arguments={
                    "--CONFIG_S3_PATH": CONFIG_S3_PATH,
                    "--DATASET_NAME": dataset,
                    "--BATCH_ID": batch_id,
                },
            )
            run_id = resp["JobRunId"]
            print(f"Started Glue job {BRONZE_JOB_NAME} ({run_id}) for {dataset}")
            started.append({"dataset": dataset, "job_run_id": run_id})

    return {
        "statusCode": 200,
        "body": json.dumps({"started": started, "skipped": skipped}),
    }
