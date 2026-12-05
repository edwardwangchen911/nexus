import json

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
