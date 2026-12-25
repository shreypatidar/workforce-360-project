import json
import sys
from datetime import datetime, timezone

import boto3
from pyspark.context import SparkContext
from pyspark.sql import functions as F

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from common_utils import get_redshift_creds, read_json_s3, send_email_alert


def create_gold_tables(spark, config):
    bucket = config["s3_bucket"]
    silver = config["paths"]["silver_prefix"]

    emp_df = spark.read.parquet(f"s3://{bucket}/{silver}/hrms_employees/")
    payroll_df = spark.read.parquet(f"s3://{bucket}/{silver}/payroll/")
    att_df = spark.read.parquet(f"s3://{bucket}/{silver}/attendance/")
    rec_df = spark.read.parquet(f"s3://{bucket}/{silver}/recruitment/")

    tables = {}

    # 1. employee dimension table
    dim_employee = emp_df.select(
        "empid",
        "emp_name",
        "email",
        "department",
        "designation",
        "location",
        "hire_date",
        "status",
        "updated_at",
    ).withColumn("_gold_updated_ts", F.current_timestamp())
    tables["dim_employee"] = (dim_employee, config["gold_models"]["dim_employee"]["redshift_table"])

    # 2. department wise salary summary (joining payroll and employee)
    salary_df = (
        payroll_df.alias("p")
        .join(
            emp_df.select("empid", "emp_name", "designation", "location", "status").alias("e"),
            on="empid",
            how="left",
        )
        .groupBy("p.empid", "e.emp_name", "p.department", "e.location", "p.pay_year_month")
        .agg(
            F.sum("p.base_salary").alias("total_base_salary"),
            F.sum("p.bonus").alias("total_bonus"),
            F.sum("p.deductions").alias("total_deductions"),
            F.sum("p.net_salary").alias("total_net_salary"),
            F.count("p.payroll_id").alias("payroll_records"),
        )
        .withColumn("_gold_updated_ts", F.current_timestamp())
    )
    tables["fact_employee_payroll_gold"] = (
        salary_df,
        config["gold_models"]["fact_employee_payroll_gold"]["redshift_table"],
    )

    # 3. monthly attendance summary
    att_summary = (
        att_df.withColumn("attendance_month", F.date_format("attendance_date", "yyyy-MM"))
        .groupBy("empid", "attendance_month")
        .agg(
            F.count("attendance_date").alias("total_days_logged"),
            F.round(F.sum("hours_worked"), 2).alias("total_hours_worked"),
            F.round(F.avg("hours_worked"), 2).alias("avg_daily_hours"),
            F.sum(F.when(F.lower("attendance_status") == "present", 1).otherwise(0)).alias("present_days"),
            F.sum(F.when(F.lower("attendance_status") == "absent", 1).otherwise(0)).alias("absent_days"),
        )
        .withColumn("_gold_updated_ts", F.current_timestamp())
    )
    tables["fact_attendance_summary_gold"] = (
        att_summary,
        config["gold_models"]["fact_attendance_summary_gold"]["redshift_table"],
    )

    # 4. recruitment summary metrics
    rec_summary = (
        rec_df.withColumn("applied_month", F.date_format("applied_date", "yyyy-MM"))
        .groupBy("department", "source_channel", "applied_month")
        .agg(
            F.count("candidate_id").alias("total_applicants"),
            F.sum("hired_flag").alias("total_hired"),
            F.round(
                (F.sum("hired_flag") / F.greatest(F.count("candidate_id"), F.lit(1))) * 100, 2
            ).alias("conversion_rate_pct"),
        )
        .withColumn("_gold_updated_ts", F.current_timestamp())
    )
    tables["fact_recruitment_metrics_gold"] = (
        rec_summary,
        config["gold_models"]["fact_recruitment_metrics_gold"]["redshift_table"],
    )

    return tables


# load data into redshift using staging table + delete/insert (avoids duplicates)
def load_to_redshift(df, target_table, pk_cols, config):
    region = config.get("aws_region", "ap-south-1")
    creds = get_redshift_creds(region, config["secrets"]["redshift_secret_name"])

    jdbc_url = f"jdbc:redshift://{creds['host']}:{creds.get('port', 5439)}/{creds['dbname']}"
    stg_table = target_table + "_stg"
    temp_dir = f"s3://{config['s3_bucket']}/{config['paths']['redshift_temp_dir']}/"

    join_cond = " AND ".join([f"{target_table}.{k} = {stg_table}.{k}" for k in pk_cols])

    pre_sql = f"DROP TABLE IF EXISTS {stg_table}; CREATE TABLE {stg_table} (LIKE {target_table});"
    post_sql = (
        f"BEGIN; "
        f"DELETE FROM {target_table} USING {stg_table} WHERE {join_cond}; "
        f"INSERT INTO {target_table} SELECT * FROM {stg_table}; "
        f"DROP TABLE {stg_table}; "
        f"END;"
    )

    print(f"Upserting into Redshift table: {target_table}")
    (
        df.write.format("io.github.spark_redshift_community.spark.redshift")
        .option("url", jdbc_url)
        .option("user", creds["username"])
        .option("password", creds["password"])
        .option("dbtable", stg_table)
        .option("tempdir", temp_dir)
        .option("preactions", pre_sql)
        .option("postactions", post_sql)
        .option("aws_iam_role", creds.get("redshift_iam_role", ""))
        .mode("append")
        .save()
    )


def main():
    req_args = ["JOB_NAME", "CONFIG_S3_PATH"]
    opt_args = []
    if "--LOAD_REDSHIFT" in sys.argv:
        opt_args.append("LOAD_REDSHIFT")
    if "--BATCH_ID" in sys.argv:
        opt_args.append("BATCH_ID")

    args = getResolvedOptions(sys.argv, req_args + opt_args)
    load_rs = args.get("LOAD_REDSHIFT", "true").lower() == "true"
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

    bucket = config["s3_bucket"]
    gold_prefix = config["paths"]["gold_prefix"]
    results = []

    try:
        gold_tables = create_gold_tables(spark, config)
        for name, (df, rs_table) in gold_tables.items():
            out_path = f"s3://{bucket}/{gold_prefix}/{name}/"
            count = df.count()

            df.write.mode("overwrite").parquet(out_path)
            print(f"Saved {count} rows to {out_path}")

            if load_rs:
                pks = config["gold_models"][name]["primary_keys"]
                load_to_redshift(df, rs_table, pks, config)

            results.append(
                {
                    "model": name,
                    "records": count,
                    "path": out_path,
                    "redshift_table": rs_table if load_rs else "skipped",
                }
            )

        body = json.dumps({"batch_id": batch_id, "layer": "gold", "results": results}, indent=2)
        print("Gold job done!\n" + body)
        send_email_alert(config, f"Gold Job Success - {batch_id}", body)
        job.commit()

    except Exception as e:
        err = f"Gold job failed for batch {batch_id}. Error: {e}"
        print(err)
        send_email_alert(config, f"Gold Job Failed - {batch_id}", err)
        raise e


if __name__ == "__main__":
    main()
