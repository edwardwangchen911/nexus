"""One read may reuse pure bindings, never receipt, cutoff or current bytes."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from nexus.research import current_identity_archive, identity_sources
from unit.research.test_current_identity_archive import check, originals


def test_same_read_reuses_mapping_but_checks_every_receipt_and_cutoff(monkeypatch):
    calls = []
    native = identity_sources.parse_identity_source

    def counted(raw):
        value = native(raw)
        calls.append(
            "directory"
            if "fields" in value
            else "receipt"
            if "http_status" in value
            else "submissions"
        )
        return value

    monkeypatch.setattr(identity_sources, "parse_identity_source", counted)
    monkeypatch.setattr(current_identity_archive, "parse_identity_source", counted)
    now = datetime(2026, 1, 8, 14, tzinfo=UTC)
    data = originals(now)
    with identity_sources.identity_source_parse_scope():
        first = check(data, now)
        assert check(data, now) == first
        assert calls.count("directory") == 1
        assert calls.count("submissions") == 1
        assert calls.count("receipt") == 4
        with pytest.raises(ValueError, match="RESEARCH_IDENTITY_SOURCE_INVALID"):
            check(data, now - timedelta(microseconds=1))
        changed = (
            data[0],
            data[1].replace(b'"http_status": 200', b'"http_status": 201'),
            *data[2:],
        )
        with pytest.raises(ValueError, match="RESEARCH_IDENTITY_SOURCE_INVALID"):
            check(changed, now)
        with pytest.raises(ValueError, match="RESEARCH_IDENTITY_SOURCE_INVALID"):
            check((data[0] + b" ", *data[1:]), now)
    with identity_sources.identity_source_parse_scope():
        assert check(data, now) == first
    assert calls.count("directory") == 2


def test_original_digests_reused_only_inside_identity_read(monkeypatch):
    from nexus.market import current_identity

    now = datetime(2026, 1, 8, 14, tzinfo=UTC)
    data = originals(now)
    expected = check(data, now)
    native = current_identity.sha256
    originals_read = []

    def counted(value):
        if value is data[0] or value is data[2]:
            originals_read.append(value)
        return native(value)

    monkeypatch.setattr(current_identity, "sha256", counted)
    with current_identity.identity_parse_scope(), identity_sources.identity_source_parse_scope():
        assert check(data, now) == check(data, now) == expected
        assert originals_read == [data[0], data[2]]
        with pytest.raises(ValueError, match="RESEARCH_IDENTITY_SOURCE_INVALID"):
            check(data, now - timedelta(microseconds=1))
        with pytest.raises(ValueError, match="RESEARCH_IDENTITY_SOURCE_INVALID"):
            check(
                (data[0], data[1].replace(b'"http_status": 200', b'"http_status": 404'), *data[2:]),
                now,
            )


def _directory(*rows):
    return json.dumps({"fields": ["cik", "name", "ticker", "exchange"], "data": rows}).encode()


def test_directory_indexes_only_known_symbols_in_the_same_read(monkeypatch):
    calls = []
    parse = identity_sources.parse_identity_source

    def counted(raw):
        calls.append(raw)
        return parse(raw)

    monkeypatch.setattr(identity_sources, "parse_identity_source", counted)
    lookup = identity_sources.directory_binding_from_raw
    first = _directory([1, "", "A", "NYSE"], [2, "", "B", "Nasdaq"])
    other = _directory([3, "", "B", "NYSE"], [4, "", "A", "Nasdaq"], [5, "", "C", "NYSE"])
    active = True
    scope = identity_sources.IdentitySourceParses(lambda: active)
    with identity_sources.identity_source_parse_scope(reuse=scope):
        assert lookup(first, "A") == ("0000000001", "XNYS")
        assert lookup(other, "B") == ("0000000003", "XNYS")
        assert len(scope.directory) == 3
        assert lookup(other, "A") == ("0000000004", "XNAS")
        assert calls == [first, other]
        assert lookup(other, "C") == ("0000000005", "XNYS")
        assert len(calls) == 3
        with monkeypatch.context() as changed:
            changed.delitem(identity_sources._EXCHANGES, "Nasdaq")
            with pytest.raises(ValueError, match="IDENTITY_COLLECTION_MAPPING_INVALID"):
                lookup(other, "A")
        active = False
        assert lookup(other, "A") == ("0000000004", "XNAS")
        assert len(calls) == 4
    with identity_sources.identity_source_parse_scope():
        assert lookup(other, "A") == ("0000000004", "XNAS")
        assert len(calls) == 5


@pytest.mark.parametrize(
    ("others", "error"),
    [
        ([[1, "", "A", "NYSE"]] * 3, ValueError),
        ([[True, "", "A", "NYSE"]], ValueError),
        ([[0, "", "A", "NYSE"]], ValueError),
        ([[1, "", "A", "unknown"]], ValueError),
        ([[1, "", "A", []]], TypeError),
        ([[1, "", ["A"], "NYSE"]], ValueError),
    ],
)
def test_unusable_directory_candidates_do_not_mask_duplicates_or_poison_the_target(others, error):
    lookup = identity_sources.directory_binding_from_raw
    valid = [1, "", "A", "NYSE"]
    target = [2, "", "B", "Nasdaq"]
    raw = _directory(*others, target)
    with identity_sources.identity_source_parse_scope():
        assert lookup(_directory(valid), "A") == ("0000000001", "XNYS")
        assert lookup(raw, "B") == ("0000000002", "XNAS")
        with pytest.raises(error):
            lookup(raw, "A")
        with pytest.raises(ValueError, match="IDENTITY_COLLECTION_MAPPING_INVALID"):
            lookup(_directory(valid, target, [9, "bad"]), "B")


def test_additional_symbols_share_the_existing_limit_and_requested_pair_has_priority():
    lookup = identity_sources.directory_binding_from_raw
    scope = identity_sources.IdentitySourceParses(lambda: True)
    with identity_sources.identity_source_parse_scope(reuse=scope):
        for i in range(1, 128):
            lookup(_directory([i, "", "A", "NYSE"]), "A")
        raw = _directory([1, "", "A", "NYSE"], [2, "", "B", "Nasdaq"])
        assert lookup(raw, "B") == ("0000000002", "XNAS")
        assert len(scope.directory) == 128
        digest = identity_sources.identity_original_digest(raw)
        assert (digest, "B") in scope.directory and (digest, "A") not in scope.directory
        assert lookup(raw, "A") == ("0000000001", "XNYS")
        assert len(scope.directory) == 128


def test_research_checks_share_only_exact_mappings_and_clear_on_exit(monkeypatch):
    from nexus.agents.preparation_reuse import research_preparation_scope
    from nexus.paper.manual_request import account_history_evidence_scope
    from sqlalchemy.ext.asyncio import AsyncSession

    db = AsyncSession()
    parse = identity_sources.parse_identity_source
    seen = []

    def read(raw):
        seen.append(raw)
        return parse(raw)

    monkeypatch.setattr(identity_sources, "parse_identity_source", read)
    first = b'{"fields":["cik","name","ticker","exchange"],"data":[[1,"name","A","Nasdaq"]]}'
    changed = first.replace(b"[1,", b"[2,")
    with research_preparation_scope() as reuse:
        for _ in range(2):
            with account_history_evidence_scope(db):
                assert identity_sources.directory_binding_from_raw(first, "A") == (
                    "0000000001",
                    "XNAS",
                )
        with account_history_evidence_scope(db):
            assert identity_sources.directory_binding_from_raw(changed, "A") == (
                "0000000002",
                "XNAS",
            )
        assert seen == [first, changed]
    assert not reuse.mappings.directory and not reuse.mappings.submissions
    with account_history_evidence_scope(db):
        assert identity_sources.directory_binding_from_raw(first, "A") == ("0000000001", "XNAS")
    assert seen == [first, changed, first]
