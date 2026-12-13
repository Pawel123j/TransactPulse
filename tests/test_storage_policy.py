"""Local invariant checks alongside the live disposable MinIO tests."""

from unittest.mock import Mock

import pytest

from infra.init_bucket import READER, WRITER, main, provision, storage_policy


def test_reader_only_lists_and_reads_gold():
    statements = storage_policy("sample", reader=True)["Statement"]
    assert {action for s in statements for action in s["Action"]} == {
        "s3:GetBucketLocation",
        "s3:ListBucket",
        "s3:GetObject",
    }
    assert statements[1]["Condition"]["StringLike"]["s3:prefix"] == ["gold/", "gold/*"]
    assert statements[2]["Resource"] == ["arn:aws:s3:::sample/gold/*"]


def test_writer_is_scoped_to_pipeline_paths():
    objects = storage_policy("sample", reader=False)["Statement"][2]
    assert set(objects["Resource"]) == {
        f"arn:aws:s3:::sample/{prefix}/*" for prefix in ("bronze", "silver", "gold", "_checkpoints")
    }
    assert "s3:PutObject" in objects["Action"]
    assert "s3:DeleteBucket" not in objects["Action"]


@pytest.mark.parametrize("bucket", ["*", "sample/*", "sample?"])
def test_wildcards_rejected(bucket):
    with pytest.raises(ValueError):
        storage_policy(bucket, reader=True)


@pytest.mark.parametrize("user", [READER, WRITER])
def test_repeat_setup_preserves_policy(user):
    admin = Mock()
    admin.user_info.return_value = "{}"
    provision(admin, "sample", user, "r" * 40)
    policy = f"{user}-access"
    admin.attach_policy.assert_called_once_with([policy], user=user)
    admin.user_info.return_value = f'{{"policyName":"{policy}"}}'
    provision(admin, "sample", user, "s" * 40)
    assert admin.attach_policy.call_count == 1
    admin.user_info.return_value = '{"policyName":"unexpected"}'
    with pytest.raises(RuntimeError):
        provision(admin, "sample", user, "s" * 40)


def test_refuse_shared_secrets_before_contacting_storage(monkeypatch):
    monkeypatch.setenv("MINIO_ROOT_USER", "lab-root")
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", "a" * 40)
    monkeypatch.setenv("DASHBOARD_S3_SECRET", "b" * 40)
    monkeypatch.setenv("PIPELINE_S3_SECRET", "b" * 40)
    with pytest.raises(ValueError, match="distinct"):
        main()
