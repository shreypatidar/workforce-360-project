import json
import sys
from datetime import datetime, timezone

import boto3
from pyspark.context import SparkContext
from pyspark.sql import functions as F

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from common_utils import (
    apply_schema,
    check_data_quality,
    clean_text_cols,
    fix_department_names,
    read_json_s3,
    remove_duplicates,
    send_email_alert,
    write_json_s3,
)


def process_silver(spark, s3, config, dataset_name, batch_id):
    ds = config["datasets"][dataset_name]
    bucket = config["s3_bucket"]
    paths = config["paths"]

    bronze_path = f"s3://{bucket}/{paths['bronze_prefix']}/{dataset_name}/"
    silver_path = f"s3://{bucket}/{paths['silver_prefix']}/{dataset_name}/"
    bad_path = f"s3://{bucket}/{paths['quarantine_prefix']}/{dataset_name}/batch_id={batch_id}/"
    wm_path = f"s3://{bucket}/{paths['watermark_prefix']}/{dataset_name}_silver.json"

    print(f"Reading bronze data for {dataset_name} from {bronze_path}")
    df = spark.read.option("mergeSchema", "true").parquet(bronze_path)

    # read last watermark so we only process new records
    wm_col = ds.get("watermark_column")
    wm_info = read_json_s3(s3, wm_path)
    last_wm = wm_info.get("last_watermark") if wm_info else None

    if wm_col and last_wm and wm_col in df.columns:
        print(f"Filtering records where {wm_col} > {last_wm}")
        df = df.filter(F.col(wm_col).cast("string") > last_wm)

    if df.isEmpty():
        print(f"No new records for {dataset_name}")
        return {"dataset": dataset_name, "valid": 0, "bad": 0}

    # step 1: fix data types
    df, cast_errs = apply_schema(df, ds["schema"])

    # step 2: remove special chars and extra spaces
    df = clean_text_cols(df, ds.get("clean_text_columns", []))

    # step 3: standardize department names
    dept_map = config.get("standardization", {}).get("department_map", {})
    df = fix_department_names(df, ds.get("department_columns", []), dept_map)

    # step 4: data quality check -> split into good and bad rows
    good_df, bad_df = check_data_quality(df, ds.get("dq_rules", {}), cast_errs)

    bad_count = bad_df.count()
    if bad_count > 0:
        print(f"Found {bad_count} invalid rows, saving to quarantine: {bad_path}")
        bad_df.write.mode("overwrite").parquet(bad_path)

    # step 5: remove duplicates in current batch
    good_df = remove_duplicates(good_df, ds["primary_keys"], ds.get("order_by_column"))
    good_count = good_df.count()

    # step 6: merge with existing silver data so reruns don't create duplicates
    try:
        old_df = spark.read.parquet(silver_path)
        combined_df = old_df.unionByName(good_df, allowMissingColumns=True)
        final_df = remove_duplicates(combined_df, ds["primary_keys"], ds.get("order_by_column"))
    except Exception:
        print(f"No existing silver data for {dataset_name}, creating first load")
        final_df = good_df

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    part_cols = [c for c in ds.get("partition_columns", []) if c in final_df.columns]

    if part_cols:
        final_df.write.mode("overwrite").partitionBy(*part_cols).parquet(silver_path)
    else:
        final_df.write.mode("overwrite").parquet(silver_path)

    # step 7: update watermark file in s3
    if wm_col and wm_col in good_df.columns:
        row = good_df.agg(F.max(F.col(wm_col)).cast("string").alias("max_val")).collect()
        new_wm = row[0]["max_val"] if row else None
        if new_wm:
            write_json_s3(
                s3,
                wm_path,
                {
                    "dataset": dataset_name,
                    "watermark_column": wm_col,
                    "last_watermark": new_wm,
                    "batch_id": batch_id,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
            )

    print(f"Silver done for {dataset_name}: valid={good_count}, bad={bad_count}")
    return {"dataset": dataset_name, "valid": good_count, "bad": bad_count, "path": silver_path}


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
            res = process_silver(spark, s3, config, ds, batch_id)
            results.append(res)

        body = json.dumps({"batch_id": batch_id, "layer": "silver", "results": results}, indent=2)
        print("Silver job done!\n" + body)
        send_email_alert(config, f"Silver Job Success - {batch_id}", body)
        job.commit()

    except Exception as e:
        err = f"Silver job failed for batch {batch_id}. Error: {e}"
        print(err)
        send_email_alert(config, f"Silver Job Failed - {batch_id}", err)
        raise e


if __name__ == "__main__":
    main()
