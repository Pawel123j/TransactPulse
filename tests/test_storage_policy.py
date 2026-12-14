"""Local invariant checks alongside the live disposable MinIO tests."""

import json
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


def _configured_storage(monkeypatch, users, policies, mappings):
    for name, value in {
        "MINIO_ROOT_USER": "synthetic-root",
        "MINIO_ROOT_PASSWORD": "a" * 40,
        "DASHBOARD_S3_SECRET": "b" * 40,
        "PIPELINE_S3_SECRET": "c" * 40,
        "LAKEHOUSE_BUCKET": "sample",
    }.items():
        monkeypatch.setenv(name, value)

    admin = Mock()
    admin.user_list.return_value = json.dumps(users)
    admin.policy_list.return_value = json.dumps(policies)
    admin.get_policy_entities.side_effect = lambda users, groups, policies: json.dumps(
        {"policyMappings": [item for item in mappings if item["policy"] in policies]}
    )
    admin.user_info.side_effect = lambda name: json.dumps(users[name])
    s3 = Mock()
    monkeypatch.setattr("infra.init_bucket.MinioAdmin", Mock(return_value=admin))
    monkeypatch.setattr("infra.init_bucket.boto3.client", Mock(return_value=s3))
    return admin, s3


def _existing_accounts():
    users = {
        user: {"status": "enabled", "policyName": f"{user}-access"} for user in (READER, WRITER)
    }
    policies = {
        f"{user}-access": storage_policy("sample", reader=user == READER)
        for user in (READER, WRITER)
    }
    mappings = [{"policy": f"{user}-access", "users": [user]} for user in users]
    return users, policies, mappings


@pytest.mark.parametrize(
    "change",
    [
        {"status": "disabled"},
        {"memberOf": ["other"]},
        {"policyName": "unrelated"},
        {"policyName": ""},
    ],
)
def test_reject_writer_conflict_before_changing_either_identity(monkeypatch, change):
    users, policies, mappings = _existing_accounts()
    users[WRITER].update(change)
    admin, s3 = _configured_storage(monkeypatch, users, policies, mappings)
    with pytest.raises(RuntimeError, match="reserved"):
        main()
    admin.policy_add.assert_not_called()
    admin.user_add.assert_not_called()
    admin.attach_policy.assert_not_called()
    s3.create_bucket.assert_not_called()


@pytest.mark.parametrize("conflict", ["user", "group", "orphan", "missing", "ambiguous"])
def test_do_not_repurpose_reserved_policies(monkeypatch, conflict):
    users, policies, mappings = _existing_accounts()
    if conflict == "user":
        mappings[1]["users"].append("other")
    elif conflict == "group":
        mappings[1]["groups"] = ["other"]
    elif conflict == "orphan":
        del users[WRITER]
    elif conflict == "missing":
        del policies[f"{WRITER}-access"]
    else:
        mappings.clear()
    admin, _ = _configured_storage(monkeypatch, users, policies, mappings)
    with pytest.raises(RuntimeError, match="reserved"):
        main()
    admin.user_add.assert_not_called()
    admin.policy_add.assert_not_called()
    admin.attach_policy.assert_not_called()


def test_rotate_only_expected_service_accounts(monkeypatch):
    admin, _ = _configured_storage(monkeypatch, *_existing_accounts())
    main()
    assert [call.args[0] for call in admin.user_add.call_args_list] == [READER, WRITER]
    admin.attach_policy.assert_not_called()


def test_fresh_setup_is_possible_with_other_unrelated_accounts(monkeypatch):
    users = {"other": {"status": "enabled"}}
    admin, _ = _configured_storage(monkeypatch, users, {"unrelated": {}}, [])
    admin.user_add.side_effect = lambda name, _: users.update({name: {"status": "enabled"}})
    admin.attach_policy.side_effect = lambda policies, user: users[user].update(
        policyName=policies[0]
    )
    main()
    assert [c.kwargs["user"] for c in admin.attach_policy.call_args_list] == [READER, WRITER]
