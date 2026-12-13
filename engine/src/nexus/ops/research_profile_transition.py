"""Check one exact Sol/Astra configuration delta, never grant research admission."""

import hashlib
import os
import re
import stat
from dataclasses import dataclass
from decimal import Decimal
from io import StringIO
from pathlib import Path
from uuid import UUID

from dotenv.parser import parse_stream
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.platform_profile import sol_business_units_version
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import AgentRuntimeMode, EngineSettings

_SOL = "gpt-6.1-sol"
_ASTRA = "gpt-6.3-astra"
_BUDGET = {_SOL: "13.00", _ASTRA: "43.00"}
_CONFIG = "NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID"
_MODELS = ("OPENAI_REASONING_MODEL", "OPENAI_EXTRACTION_MODEL")
_DAILY = "AGENT_DAILY_BUDGET_USD"
_ALIASES = {
    "AGENT_REASONING_MODEL_ID",
    "AGENT_EXTRACTION_MODEL_ID",
    "AGENT_PAPER_FORMAL_MODEL_CONFIG_ID",
}


def _reverse_template(
    contents: bytes, *, target: str, target_id: UUID, source: str
) -> tuple[bytes, bytes] | None:
    """Require four unique canonical assignments, retaining every unrelated byte."""
    if not 0 < len(contents) <= 1024 * 1024 or b"${" in contents or b"\x00" in contents:
        return None
    values = {**dict.fromkeys(_MODELS, target), _DAILY: _BUDGET[target], _CONFIG: str(target_id)}
    found: set[str] = set()
    for binding in parse_stream(StringIO(contents.decode("utf-8"), newline="")):
        key = (binding.key or "").upper()
        if binding.error or key in _ALIASES:
            return None
        if key in values:
            if (
                key in found
                or binding.key != key
                or binding.value != values[key]
                or binding.original.string.splitlines()[-1] != f"{key}={values[key]}"
            ):
                return None
            found.add(key)
    if found != values.keys():
        return None

    # Replacing only full assignments also rejects quotes, export, extra spaces,
    # duplicate assignments hidden in multiline values and partial replacements.
    for key in (*_MODELS, _DAILY):
        old_value = source if key in _MODELS else _BUDGET[source]
        contents, count = re.subn(
            rb"(?m)^" + re.escape(f"{key}={values[key]}".encode()) + rb"(?=\r?$)",
            f"{key}={old_value}".encode(),
            contents,
        )
        if count != 1:
            return None
    matches = re.split(rb"(?m)^" + f"{_CONFIG}={target_id}".encode() + rb"(?=\r?$)", contents)
    if len(matches) != 2:
        return None
    return matches[0] + f"{_CONFIG}=".encode(), matches[1]


def _compact(model: AgentModelConfigRecord | None, expected: str) -> bool:
    if model is None or model.model_id != expected:
        return False
    try:
        # This recomputes the complete frozen profile, including price and wire hashes.
        return sol_business_units_version(model) == COMPACT_PLATFORM_UNITS_VERSION
    except ValueError:
        return False


@dataclass(frozen=True)
class ProfileTransition:
    """Ephemeral evidence only. Never retain credentials or a copy of the env file."""

    env_file: Path
    source_hash: str
    target_hash: str
    stop: str


def prepare_profile_transition(
    env_file: Path,
    contents: bytes,
    old_digest: object,
    settings: EngineSettings,
    *,
    stop: str,
    rollback_hash: object,
) -> ProfileTransition | None:
    """Check the proposed delta. Both frozen identities still need a database proof."""
    target = settings.openai_reasoning_model
    target_id = settings.agent_paper_formal_model_config_id
    target_hash = hashlib.sha256(contents).hexdigest()
    if (
        not isinstance(old_digest, str)
        or re.fullmatch(r"[0-9a-f]{64}", old_digest) is None
        or old_digest == target_hash
        or not settings.agent_paper_cycle_enabled
        or not settings.agent_paper_manual_enabled
        or settings.formal_budget_protection_enabled
        or settings.agent_runtime_mode is not AgentRuntimeMode.RESPONSES
        or target is None
        or target not in _BUDGET
        or target == _SOL
        and target_hash != rollback_hash
        or settings.openai_extraction_model != target
        or settings.agent_daily_budget_usd != Decimal(_BUDGET[target])
        or not isinstance(target_id, UUID)
    ):
        return None
    source = _ASTRA if target == _SOL else _SOL
    try:
        template = _reverse_template(contents, target=target, target_id=target_id, source=source)
    except ValueError:
        return None
    if template is None:
        return None
    return ProfileTransition(env_file, old_digest, target_hash, stop)


def _read_bound_file(proof: ProfileTransition) -> bytes:
    path = proof.env_file
    identity = path.stat(follow_symlinks=False)
    if (
        path.resolve() != path
        or not stat.S_ISREG(identity.st_mode)
        or stat.S_IMODE(identity.st_mode) != 0o600
        or identity.st_uid != os.getuid()
        or identity.st_nlink != 1
        or not 0 < identity.st_size <= 1024 * 1024
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    contents = path.read_bytes()
    if hashlib.sha256(contents).hexdigest() != proof.target_hash:
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    return contents


async def proven_source_settings(
    session: AsyncSession, proof: ProfileTransition, settings: EngineSettings
) -> EngineSettings:
    """Prove both compact models in the same read-only snapshot as the old heartbeat.

    Only the source worker identity uses these settings. All readiness, admission
    and successor work continue to use the current profile and current budget.
    """
    target = settings.openai_reasoning_model
    target_id = settings.agent_paper_formal_model_config_id
    if target not in _BUDGET or target is None or not isinstance(target_id, UUID):
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    source = _ASTRA if target == _SOL else _SOL
    contents = _read_bound_file(proof)
    template = _reverse_template(contents, target=target, target_id=target_id, source=source)
    if template is None or not _compact(
        await session.get(AgentModelConfigRecord, target_id), target
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    prefix, suffix = template
    candidates = await session.scalars(
        select(AgentModelConfigRecord.id).where(AgentModelConfigRecord.model_id == source)
    )
    for old_id in candidates:
        if old_id == target_id:
            continue
        original = prefix + str(old_id).encode("ascii") + suffix
        if hashlib.sha256(original).hexdigest() != proof.source_hash:
            continue
        if not _compact(await session.get(AgentModelConfigRecord, old_id), source):
            break
        _read_bound_file(proof)
        return settings.model_copy(
            update={
                "openai_reasoning_model": source,
                "openai_extraction_model": source,
                "agent_daily_budget_usd": Decimal(_BUDGET[source]),
                "agent_paper_formal_model_config_id": old_id,
            }
        )
    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
