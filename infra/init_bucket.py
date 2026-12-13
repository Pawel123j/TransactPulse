"""Bootstrap scoped application identities on the dedicated local MinIO instance."""

import json
import os
import re

import boto3
from botocore.exceptions import ClientError
from minio import MinioAdmin
from minio.credentials import StaticProvider

ENDPOINT = "minio:9000"
READER = "tp-gold-reader"
WRITER = "tp-pipeline"


def storage_policy(bucket: str, *, reader: bool) -> dict:
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("Invalid lakehouse bucket name")
    arn = f"arn:aws:s3:::{bucket}"
    prefixes = ["gold"] if reader else ["bronze", "silver", "gold", "_checkpoints"]
    listing = {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [arn]}
    operations = ["s3:GetObject"]
    if reader:
        listing["Condition"] = {"StringLike": {"s3:prefix": ["gold/", "gold/*"]}}
    else:
        # S3A checks the bucket at startup and manages temporary Delta objects.
        operations.extend(
            [
                "s3:PutObject",
                "s3:DeleteObject",
                "s3:AbortMultipartUpload",
                "s3:ListMultipartUploadParts",
            ]
        )
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetBucketLocation"], "Resource": [arn]},
            listing,
            {
                "Effect": "Allow",
                "Action": operations,
                "Resource": [f"{arn}/{prefix}/*" for prefix in prefixes],
            },
        ],
    }


def provision(admin: MinioAdmin, bucket: str, user: str, password: str) -> None:
    policy = f"{user}-access"
    admin.policy_add(policy, policy=storage_policy(bucket, reader=user == READER))
    admin.user_add(user, password)
    info = json.loads(admin.user_info(user))
    if info.get("memberOf") or info.get("policyName") not in (None, "", policy):
        raise RuntimeError("Unexpected MinIO grants on a reserved service identity")
    if not info.get("policyName"):
        admin.attach_policy([policy], user=user)


def main() -> None:
    root = os.environ["MINIO_ROOT_USER"]
    password = os.environ["MINIO_ROOT_PASSWORD"]
    reader = os.environ["DASHBOARD_S3_SECRET"]
    writer = os.environ["PIPELINE_S3_SECRET"]
    if root in {READER, WRITER} or len({password, reader, writer}) != 3:
        raise ValueError("Use distinct storage identities and credentials")
    if min(len(reader), len(writer)) < 32:
        raise ValueError("Generate independent service credentials with init_local.py")
    bucket = os.environ["LAKEHOUSE_BUCKET"]
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{ENDPOINT}",
        aws_access_key_id=root,
        aws_secret_access_key=password,
        region_name="us-east-1",
    )
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        client.create_bucket(Bucket=bucket)

    admin = MinioAdmin(endpoint=ENDPOINT, credentials=StaticProvider(root, password), secure=False)
    provision(admin, bucket, READER, reader)
    provision(admin, bucket, WRITER, writer)


if __name__ == "__main__":
    main()
