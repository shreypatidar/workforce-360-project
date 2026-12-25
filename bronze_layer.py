import json
import sys
from datetime import datetime, timezone

import boto3
from pyspark.context import SparkContext
from pyspark.sql import functions as F

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from common_utils import fix_column_names, read_json_s3, send_email_alert


def load_to_bronze(spark, config, dataset_name, batch_id):
    ds = config["datasets"][dataset_name]
    bucket = config["s3_bucket"]
    paths = config["paths"]

    input_path = f"s3://{bucket}/{paths['staging_prefix']}/{dataset_name}/"
    output_path = f"s3://{bucket}/{paths['bronze_prefix']}/{dataset_name}/"
    file_format = ds.get("source_format", "csv")
    options = ds.get("source_options", {})

    print(f"Reading {dataset_name} from {input_path}")
    reader = spark.read.format(file_format)
    for k, v in options.items():
        reader = reader.option(k, v)

    df = reader.load(input_path)
    df = fix_column_names(df)

    total = df.count()
    if total == 0:
        print(f"No data found for {dataset_name}")
        return {"dataset": dataset_name, "records": 0}

    # add basic metadata columns for tracking
    df = (
        df.withColumn("_source_system", F.lit(ds["source_system"]))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_ingestion_date", F.current_date())
    )

    df.write.mode("append").option("mergeSchema", "true").partitionBy("_ingestion_date").parquet(
        output_path
    )

    print(f"Saved {total} rows to {output_path}")
    return {"dataset": dataset_name, "records": total, "path": output_path}


def main():
    req_args = ["JOB_NAME", "CONFIG_S3_PATH", "DATASET_NAME"]
    opt_args = ["BATCH_ID"] if "--BATCH_ID" in sys.argv else []
    args = getResolvedOptions(sys.argv, req_args + opt_args)

    dataset_name = args["DATASET_NAME"].strip()
    batch_id = args.get("BATCH_ID") or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    sc = SparkContext()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    s3 = boto3.client("s3")
    config = read_json_s3(s3, args["CONFIG_S3_PATH"])
    if config is None:
        raise Exception("Config file not found at " + args["CONFIG_S3_PATH"])

    if dataset_name == "all":
        datasets = list(config["datasets"].keys())
    else:
        datasets = [dataset_name]

    results = []
    try:
        for ds in datasets:
            if ds not in config["datasets"]:
                raise Exception(f"Dataset '{ds}' is missing in pipeline_config.json")
            res = load_to_bronze(spark, config, ds, batch_id)
            results.append(res)

        body = json.dumps({"batch_id": batch_id, "layer": "bronze", "results": results}, indent=2)
        print("Bronze job done!\n" + body)
        send_email_alert(config, f"Bronze Job Success - {batch_id}", body)
        job.commit()

    except Exception as e:
        err = f"Bronze job failed for batch {batch_id}. Error: {e}"
        print(err)
        send_email_alert(config, f"Bronze Job Failed - {batch_id}", err)
        raise e


if __name__ == "__main__":
    main()
