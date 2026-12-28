"""Frozen terminal membership must mask later observations independently."""

from itertools import product
from uuid import uuid4

import pytest
from nexus.agents.research_stages import proof_rows as records
from nexus.paper.history_seal import terminal_proof_read_scope
from nexus.workbench import history_versions


@pytest.mark.parametrize("observed,verified,cleaned,platform", product((False, True), repeat=4))
def test_frozen_columns_follow_the_terminal_only(
    monkeypatch, observed, verified, cleaned, platform
):
    session, run = object(), uuid4()
    original = {
        "stage": 1,
        "response_hash": "response" if observed else None,
        "verified": False if verified else None,
        "confirmed": False if cleaned else None,
    }
    terminal = {"evidence": [original]}
    auth = dict(
        run_id=run,
        stage=1,
        wire_hash="wire",
        schema_hash="schema",
        response_hash="response",
        input_tokens=14,
        output_tokens=3,
        valid=True,
        eligible=False,
        verified=False,
        confirmed=False,
        frozen_binding="binding" if platform else None,
        frozen_response="answer",
    )
    member = records.MemberRows(terminal, (auth,))
    monkeypatch.setattr(
        records, "member_rows", lambda s, r: member if s is session and r == run else None
    )
    monkeypatch.setattr(history_versions, "inputs_supported", lambda s: True)

    def projection():
        return records.display_evidence(session, run, member, terminal)

    assert projection() is None
    with terminal_proof_read_scope(session):
        expected = {
            **original,
            "wire_hash": "wire",
            "schema_hash": "schema",
            "input_tokens": 14 if observed else None,
            "output_tokens": 3 if observed else None,
            "valid": True if observed else None,
            "eligible": False if observed else None,
        }
        if platform:
            expected.update(
                platform_binding="binding", platform_response="answer" if observed else None
            )
        assert projection() == [expected]
        assert records.display_evidence(session, run, member, dict(terminal)) is None
        assert records.display_evidence(session, uuid4(), member, terminal) is None
        auth["response_hash"] = "changed"
        assert projection()[0]["response_hash"] == ("changed" if observed else None)
        monkeypatch.setattr(history_versions, "inputs_supported", lambda s: False)
        assert projection() is None


@pytest.mark.parametrize(
    "snapshot",
    [
        None,
        {},
        [{}],
        [{"stage": 1}],
        [{"stage": 1, "confirmed": True, "verified": False, "response_hash": None}] * 2,
    ],
)
def test_invalid_shape_falls_back_to_original_reader(monkeypatch, snapshot):
    session, run = object(), uuid4()
    terminal = {"evidence": snapshot}
    member = records.MemberRows(terminal, ({"frozen_binding": None, "run_id": run, "stage": 1},))
    monkeypatch.setattr(records, "member_rows", lambda *_: member)
    monkeypatch.setattr(history_versions, "inputs_supported", lambda s: True)
    with terminal_proof_read_scope(session):
        assert records.display_evidence(session, run, member, terminal) is None
