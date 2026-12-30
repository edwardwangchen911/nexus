"""Only fixed local refusal codes enter the durable stage failure audit."""

import pytest
from nexus.agents.codex_sdk import CodexInvocationError
from nexus.agents.research_stages.executor import stage_failure_code
from nexus.agents.research_stages.protocol import ProtocolRejected


@pytest.mark.parametrize(
    "code",
    [
        "HOST_READ_PROBE_STATE_INVALID",
        "MANUAL_HOST_NOT_READY",
        "STOPPED_OR_DEADLINE",
        "SEC_RESEARCH_PERMISSION_BUSY",
        "SEC_RESEARCH_PERMISSION_INVALID",
        "SINGLE_SOL_SUCCESSOR_HISTORY_BLOCKED",
        "SUCCESSOR_BUDGET_LOCK_BUSY",
        "FORMAL_SUCCESSOR_HISTORY_BLOCKED",
        "MONITOR_ORIGINAL_OCCUPANCY_BLOCKED",
        "ALREADY_AUTHORIZED",
    ],
)
def test_fixed_authorization_refusal_is_preserved(code):
    assert stage_failure_code(ProtocolRejected(code), phase="authorization") == code


@pytest.mark.parametrize(
    "error,phase",
    [
        (ProtocolRejected("HOST_READ_PROBE_STATE_INVALID secret-canary"), "authorization"),
        (ProtocolRejected("secret-canary"), "authorization"),
        (ProtocolRejected("HOST_READ_PROBE_STATE_INVALID"), "transport"),
        (ValueError("HOST_READ_PROBE_STATE_INVALID"), "authorization"),
        (RuntimeError("HOST_READ_PROBE_STATE_INVALID"), "authorization"),
    ],
)
def test_unknown_or_wrong_origin_never_leaks(error, phase):
    assert stage_failure_code(error, phase=phase) == "RESEARCH_FAILURE_UNCLASSIFIED"


def test_existing_compile_code_keeps_its_meaning():
    assert (
        stage_failure_code(ValueError("PLATFORM_INPUT_TOO_LARGE"), phase="compile")
        == "PLATFORM_INPUT_TOO_LARGE"
    )


def test_input_guard_stop_is_a_fixed_local_code():
    error = CodexInvocationError("CODEX_RESEARCH_STOPPED", provider_call_started=False)
    assert stage_failure_code(error, phase="input_preparation") == "CODEX_RESEARCH_STOPPED"


@pytest.mark.parametrize(
    "reason,started,phase",
    [
        ("CODEX_RESEARCH_STOPPED", True, "input_preparation"),
        ("CODEX_RESEARCH_STOPPED", None, "input_preparation"),
        ("CODEX_RESEARCH_STOPPED", False, "transport"),
        ("CODEX_RESEARCH_STOPPED secret-canary", False, "input_preparation"),
        ("CODEX_TIMEOUT", False, "input_preparation"),
    ],
)
def test_only_explicit_uncalled_input_guard_is_a_dispatch_stop(reason, started, phase):
    error = CodexInvocationError(reason, provider_call_started=started)
    assert stage_failure_code(error, phase=phase) == "RESEARCH_FAILURE_UNCLASSIFIED"
    assert stage_failure_code(ValueError(reason), phase=phase) == "RESEARCH_FAILURE_UNCLASSIFIED"
