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


def _check_binding(admin: MinioAdmin, user: str, policy: str) -> None:
    info = json.loads(admin.user_info(user))
    if info.get("status") != "enabled" or info.get("memberOf") or info.get("policyName") != policy:
        raise RuntimeError("Unexpected MinIO grants or status on a reserved service identity")

    # Replacing a shared policy would also change access for unrelated principals.
    result = json.loads(admin.get_policy_entities(users=[], groups=[], policies=[policy]))
    mappings = result.get("policyMappings") or []
    if (
        len(mappings) != 1
        or mappings[0].get("policy") != policy
        or mappings[0].get("users") != [user]
        or mappings[0].get("groups")
    ):
        raise RuntimeError("Expected a dedicated MinIO policy for the reserved identity")


def preflight(admin: MinioAdmin) -> None:
    """Check both names before rotating either secret or changing any policy."""
    users = json.loads(admin.user_list())
    policies = json.loads(admin.policy_list())
    if not isinstance(users, dict) or not isinstance(policies, dict):
        raise RuntimeError("Cannot verify reserved MinIO identities")
    for user in (READER, WRITER):
        policy = f"{user}-access"
        if (user in users) != (policy in policies):
            raise RuntimeError("Incomplete reserved MinIO identity and policy pair")
        if user in users:
            _check_binding(admin, user, policy)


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
    admin = MinioAdmin(endpoint=ENDPOINT, credentials=StaticProvider(root, password), secure=False)
    preflight(admin)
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

    provision(admin, bucket, READER, reader)
    provision(admin, bucket, WRITER, writer)


if __name__ == "__main__":
    main()
