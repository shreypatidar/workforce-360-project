import json
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError
from pyspark.sql import Window
from pyspark.sql import functions as F


# split s3://bucket/key into bucket and key
def split_s3_path(s3_path):
    parsed = urlparse(s3_path)
    return parsed.netloc, parsed.path.lstrip("/")


# read a json file from s3 (used for config and watermark)
def read_json_s3(s3_client, s3_path):
    bucket, key = split_s3_path(s3_path)
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        data = obj["Body"].read().decode("utf-8")
        return json.loads(data)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise e


# save json file to s3
def write_json_s3(s3_client, s3_path, data):
    bucket, key = split_s3_path(s3_path)
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(data, indent=2, default=str).encode("utf-8"),
        ContentType="application/json",
    )


# fetch redshift credentials from secrets manager
def get_redshift_creds(region, secret_name):
    client = boto3.client("secretsmanager", region_name=region)
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


# send email notification using SES
def send_email_alert(config, subject, message):
    notif = config.get("notifications", {})
    if not notif.get("ses_enabled", False):
        return

    ses = boto3.client("ses", region_name=config.get("aws_region", "ap-south-1"))
    try:
        ses.send_email(
            Source=notif["sender_email"],
            Destination={"ToAddresses": notif["recipient_emails"]},
            Message={
                "Subject": {"Data": subject},
                "Body": {"Text": {"Data": message}},
            },
        )
        print("Email sent:", subject)
    except ClientError as e:
        # don't stop the job just because email failed
        print("Could not send SES email:", e)


# make all column names lowercase with underscores
def fix_column_names(df):
    for col in df.columns:
        new_col = col.strip().lower().replace(" ", "_").replace("-", "_").replace("/", "_")
        if new_col != col:
            df = df.withColumnRenamed(col, new_col)
    return df


# cast columns according to schema from config file
# also keep track of rows where casting failed
def apply_schema(df, schema_dict):
    cast_err_cols = []
    for col_name, dtype in schema_dict.items():
        if dtype == "integer":
            dtype = "int"
        elif dtype == "long":
            dtype = "bigint"

        if col_name not in df.columns:
            print("Adding missing column:", col_name)
            df = df.withColumn(col_name, F.lit(None).cast(dtype))
            continue

        old_col = "raw_" + col_name
        df = df.withColumn(old_col, F.col(col_name))
        df = df.withColumn(col_name, F.col(col_name).cast(dtype))

        if dtype != "string":
            err_col = "err_" + col_name
            df = df.withColumn(
                err_col,
                F.when(
                    F.col(old_col).isNotNull()
                    & (F.trim(F.col(old_col).cast("string")) != "")
                    & F.col(col_name).isNull(),
                    F.lit("bad_type_" + col_name),
                ).otherwise(None),
            )
            cast_err_cols.append(err_col)

        df = df.drop(old_col)

    return df, cast_err_cols


# remove unwanted special chars and extra spaces
def clean_text_cols(df, cols):
    for c in cols:
        if c in df.columns:
            df = df.withColumn(c, F.regexp_replace(F.col(c), r"[^a-zA-Z0-9\s.,@\-_&()]", ""))
            df = df.withColumn(c, F.regexp_replace(F.col(c), r"\s+", " "))
            df = df.withColumn(c, F.trim(F.col(c)))
    return df


# fix inconsistent department names like "hr", "IT", "engg" etc.
def fix_department_names(df, dept_cols, dept_map):
    if not dept_cols or not dept_map:
        return df

    items = []
    for k, v in dept_map.items():
        items.append(F.lit(k))
        items.append(F.lit(v))
    mapping_expr = F.create_map(*items)

    for c in dept_cols:
        if c in df.columns:
            key = F.lower(F.trim(F.col(c)))
            df = df.withColumn(c, F.coalesce(mapping_expr[key], F.initcap(F.trim(F.col(c)))))
    return df


# run data quality checks and separate good rows and bad rows
def check_data_quality(df, dq_rules, cast_err_cols):
    # fill default values first
    defaults = dq_rules.get("defaults", {})
    for col_name, val in defaults.items():
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.when(F.col(col_name).isNull(), F.lit(val)).otherwise(F.col(col_name)),
            )

    errors = []
    for ec in cast_err_cols:
        if ec in df.columns:
            errors.append(F.col(ec))

    for col_name in dq_rules.get("not_null", []):
        if col_name in df.columns:
            errors.append(
                F.when(
                    F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == ""),
                    F.lit("missing_" + col_name),
                )
            )

    for col_name in dq_rules.get("non_negative", []):
        if col_name in df.columns:
            errors.append(
                F.when(
                    F.col(col_name).isNotNull() & (F.col(col_name) < 0),
                    F.lit("negative_" + col_name),
                )
            )

    if len(errors) > 0:
        df = df.withColumn("dq_error_reason", F.concat_ws(";", F.array(*errors)))
        good_df = df.filter(F.col("dq_error_reason") == "").drop("dq_error_reason", *cast_err_cols)
        bad_df = df.filter(F.col("dq_error_reason") != "").drop(*cast_err_cols)
    else:
        good_df = df.drop(*cast_err_cols)
        bad_df = df.limit(0).drop(*cast_err_cols)

    return good_df, bad_df


# keep only latest row for each primary key to avoid duplicates
def remove_duplicates(df, pk_cols, order_col):
    valid_pks = [c for c in pk_cols if c in df.columns]
    if not valid_pks:
        return df.dropDuplicates()

    if order_col and order_col in df.columns:
        sort_expr = F.col(order_col).desc_nulls_last()
    else:
        sort_expr = F.col("_ingestion_ts").desc_nulls_last()

    win = Window.partitionBy(*valid_pks).orderBy(sort_expr)
    df = df.withColumn("row_num", F.row_number().over(win))
    df = df.filter(F.col("row_num") == 1).drop("row_num")
    return df
