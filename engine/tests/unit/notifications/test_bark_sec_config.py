import json
from uuid import uuid4

import pytest


def test_bark_sec_config_requires_role_and_private_file(tmp_path):
    from nexus.ops.bark_sec import load_config

    path = tmp_path / "worker.json"
    payload = {
        "role": "worker",
        "DATABASE_URL": "postgresql+asyncpg://fixture@127.0.0.1/isolated",
        "NEXUS_BARK_DEVICE_KEY": "fixture-device",
        "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
        "NEXUS_BARK_SEC_CONSUMER_KEY": "c" * 64,
    }
    path.write_text(json.dumps(payload))
    path.chmod(0o644)  # Exercise the non-private fixture even under umask 077.
    with pytest.raises(ValueError, match="BARK_SEC_CONFIG_INVALID"):
        load_config(path, "worker")
    path.chmod(0o600)
    assert len(load_config(path, "worker").identity().recipient_digest) == 64
    with pytest.raises(ValueError, match="BARK_SEC_CONFIG_INVALID"):
        load_config(path, "operator")
    link = tmp_path / "linked.json"
    link.symlink_to(path)
    with pytest.raises(ValueError, match="BARK_SEC_CONFIG_INVALID"):
        load_config(link, "worker")
    path.write_text(json.dumps(payload | {"NEXUS_BARK_ENABLED": True}))
    with pytest.raises(ValueError, match="BARK_SEC_CONFIG_INVALID"):
        load_config(path, "worker")


@pytest.mark.parametrize("question", ["msg_" + "a" * 50, "call_" + "a" * 32])
def test_handset_approval_keeps_original_codex_source_references(question):
    from nexus.notifications.handset_receipts import HandsetApproval

    answer = uuid4()
    payload = {
        field: str(uuid4())
        for field in (
            "operation_id",
            "rule_id",
            "event_id",
            "outbox_id",
            "attempt_id",
            "source_thread_id",
        )
    }
    payload.update(
        confirmed_at="2026-11-23T14:39:42Z",
        source_question_id=question,
        source_answer_id=f"msg_{answer}",
        source_authorization_id=str(answer),
    )
    approval = HandsetApproval.model_validate(payload).model_dump(mode="json")
    assert approval["source_question_id"] == question
    assert approval["source_answer_id"] == f"msg_{answer}"
    assert approval["source_authorization_id"] == str(answer)
    with pytest.raises(ValueError):
        HandsetApproval.model_validate(payload | {"source_question_id": str(answer)})
    for invalid in (
        "msg_" + "a" * 49,
        "call_" + "a" * 31,
        "call_" + "a" * 33,
        "call_" + "A" * 32,
        "call_" + "ａ" * 32,
        "call_" + "a" * 32 + "\n",
        " call_" + "a" * 32,
    ):
        with pytest.raises(ValueError):
            HandsetApproval.model_validate(payload | {"source_question_id": invalid})
    for field in ("source_answer_id", "source_authorization_id"):
        with pytest.raises(ValueError):
            HandsetApproval.model_validate(payload | {field: "call_" + "a" * 32})
