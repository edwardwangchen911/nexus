from datetime import UTC, datetime, timedelta
from uuid import uuid4

from scripts import monitor_coverage as coverage

AT = datetime(2026, 12, 21, 19, 20, tzinfo=UTC)
SLOT = AT.isoformat()


def _rows():
    return [
        dict(
            slot=SLOT,
            op=str(uuid4()),
            created_at=AT + timedelta(milliseconds=ms),
            paired=received,
        )
        for ms, received in ((0, True), (8269, False))
    ]


def _log(row):
    return (
        "sec_atom_candidate_unverified stage=public_http elapsed_ms=1114 "
        f"code=candidate_window_expired operation_id={row['op']} "
        "http_phase=response_headers http_phase_ms=331 untrusted=never_return"
    ).encode()


def test_only_matching_operation_explains_unconfirmed_without_exposing_log(monkeypatch):
    rows = _rows()
    skip = (
        f"sec_atom_candidate_skipped stage=before_claim code=SEC_ATOM_WINDOW_INSUFFICIENT "
        f"scheduled_at={AT} position=2 remaining_ms=3100 required_ms=5000"
    ).encode()
    logs = [_log(row) for row in rows] + [skip, skip.replace(b"19:20", b"19:25")]
    monkeypatch.setattr(coverage, "_local_lines", lambda: ("tail_only", logs))
    result = coverage.atom_summary([SLOT], rows, scan_log=True)
    assert result["unconfirmed"] == result["paired_audit_receipts"] == 1
    assert result["claims"] == 2 and result["short_window_skip_signals"] == 1
    assert result["unconfirmed_details"] == [
        dict(
            scheduled_utc=SLOT,
            claim_offset_ms=8269,
            phase="response_headers",
            code="candidate_window_expired",
            http_phase_ms=331,
        )
    ]
    assert "never_return" not in str(result) and rows[1]["op"] not in str(result)


def test_ambiguous_or_unavailable_log_never_proves_completion(monkeypatch):
    rows = _rows()
    for status, lines in (
        ("unavailable", []),
        ("read", [_log(rows[0])]),
        ("read", [_log(rows[1])] * 2),
    ):
        monkeypatch.setattr(coverage, "_local_lines", lambda: (status, lines))
        result = coverage.atom_summary([SLOT], rows, scan_log=True)
        assert result["unconfirmed"] == 1
        assert result["unconfirmed_details"][0]["phase"] == "unconfirmed"
        if status == "unavailable":
            assert result["short_window_skip_signals"] is None


def test_no_log_access_without_opt_in_or_elapsed_slot(monkeypatch):
    def unexpected():
        raise AssertionError

    monkeypatch.setattr(coverage, "_local_lines", unexpected)
    assert coverage.atom_summary([SLOT], _rows(), scan_log=False)["claims"] == 2
    assert coverage.atom_summary([], [], scan_log=True)["verified_elapsed_slots"] == 0


def test_untrusted_values_are_not_diagnostic_codes(monkeypatch):
    rows = _rows()
    line = (
        _log(rows[1])
        .replace(b"response_headers", b"private")
        .replace(b"candidate_window_expired", b"other_private")
    )
    monkeypatch.setattr(coverage, "_local_lines", lambda: ("read", [line]))
    result = coverage.atom_summary([SLOT], rows, scan_log=True)
    assert "private" not in str(result)
    assert result["unconfirmed_details"][0]["phase"] == "other"


def test_original_scan_log_ignores_atom_records_and_unfinished_line(tmp_path, monkeypatch):
    monkeypatch.setattr(coverage.Path, "home", lambda: tmp_path)
    folder = tmp_path / "Library/Logs/nexus-agent-paper"
    folder.mkdir(parents=True, mode=0o700)
    log = folder / "service.stderr.log"
    record = (
        '{"event":"research.monitor.scan_failed","scheduled_at":"'
        + SLOT
        + '","error_code":"MONITOR_SCAN_TIMEOUT"}'
    )
    log.write_bytes(
        _log(_rows()[0])
        + b"\n"
        + record.encode()
        + b"\n"
        + record.replace("TIMEOUT", "FAILED").encode()
    )
    log.chmod(0o600)
    assert coverage.local_scan_log({SLOT}) == dict(
        status="read",
        signals=[dict(scheduled_utc=SLOT, error_code="MONITOR_SCAN_TIMEOUT")],
    )
    log.chmod(0o644)
    assert coverage.local_scan_log({SLOT}) == dict(status="unavailable", signals=[])
