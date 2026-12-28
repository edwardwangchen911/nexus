"""Stable local binding for the account view exposed by the pinned SDK."""

import hashlib
import json

from openai_codex.generated.v2_all import ChatgptAccount


def account_fingerprint(account: ChatgptAccount) -> str:
    """Bind the exact account and plan without returning an address or login data."""
    if (
        not isinstance(account, ChatgptAccount)
        or account.type != "chatgpt"
        or account.plan_type not in ("plus", "pro")
        or not isinstance(account.email, str)
        or not account.email.strip()
        or account.email != account.email.strip()
    ):
        raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
    data = json.dumps(
        ["nexus-astra-account-v1", account.type, account.plan_type, account.email],
        separators=(",", ":"),
    )
    return hashlib.sha256(data.encode()).hexdigest()
