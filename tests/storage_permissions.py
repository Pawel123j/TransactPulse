"""Exercise IAM only on the synthetic, disposable live-test bucket."""

import os
import re
from uuid import uuid4

import boto3
from botocore.exceptions import ClientError


def denied(operation, **params):
    try:
        operation(**params)
    except ClientError as error:
        assert error.response["Error"]["Code"] == "AccessDenied"
        assert error.response["ResponseMetadata"]["HTTPStatusCode"] == 403
    else:
        raise AssertionError("Unexpected storage permission")


def main():
    bucket = os.environ["LAKEHOUSE_BUCKET"]
    if not re.fullmatch(r"tp-stage3-[a-f0-9]{32}", bucket):
        raise ValueError("A disposable CI bucket is required")

    def client(user, variable):
        return boto3.client(
            "s3",
            endpoint_url="http://minio:9000",
            aws_access_key_id=user,
            aws_secret_access_key=os.environ[variable],
            region_name="us-east-1",
        )

    reader = client("tp-gold-reader", "DASHBOARD_S3_SECRET")
    writer = client("tp-pipeline", "PIPELINE_S3_SECRET")
    key = uuid4().hex
    gold = {"Bucket": bucket, "Key": f"gold/{key}"}
    bronze = {"Bucket": bucket, "Key": f"bronze/{key}"}
    writer.put_object(**gold, Body=b"synthetic")
    writer.put_object(**bronze, Body=b"synthetic")
    try:
        assert reader.get_object(**gold)["Body"].read() == b"synthetic"
        assert reader.list_objects_v2(Bucket=bucket, Prefix="gold/")["KeyCount"] > 0
        denied(reader.put_object, **gold, Body=b"synthetic")
        denied(reader.delete_object, **gold)
        denied(reader.get_object, **bronze)
        denied(reader.list_objects_v2, Bucket=bucket, Prefix="bronze/")
        denied(writer.put_object, Bucket=bucket, Key=f"other/{key}", Body=b"synthetic")
    finally:
        writer.delete_object(**gold)
        writer.delete_object(**bronze)


if __name__ == "__main__":
    main()
