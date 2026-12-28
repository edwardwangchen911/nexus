"""Local SEC entrypoint rejects missing identity without loading model credentials."""

import json
from pathlib import Path

import pytest


def test_saved_projection_cli_uses_explicit_filing_without_loading_model_key(monkeypatch, capsys):
    from uuid import UUID

    from nexus.ops import openai_local, sec_local

    monkeypatch.chdir(Path(__file__).resolve().parents[4])
    filing_id = UUID("00000000-0000-4000-8000-000000000001")
    settings = object()
    seen = []

    def load(root, **kwargs):
        assert kwargs["load_model_key"] is False
        return settings

    async def project(actual_settings, actual_id):
        assert actual_settings is settings and actual_id == filing_id
        seen.append(actual_id)
        return {
            "facts_created": 1,
            "provider_requests": 0,
            "model_requests": 0,
            "execution_locked": True,
        }

    monkeypatch.setattr(openai_local, "local_settings", load)
    monkeypatch.setattr(sec_local, "project_saved_sec_facts", project, raising=False)
    monkeypatch.setattr(
        "sys.argv", ["nexus-openai-local", "project-sec-facts", "--filing-id", str(filing_id)]
    )
    assert openai_local.main() == 0
    assert seen == [filing_id]
    result = json.loads(capsys.readouterr().out)
    assert result["facts_created"] == 1 and result["model_requests"] == 0


@pytest.mark.parametrize("extra", [[], ["--as-of", "2026-01-01T00:00:00+00:00"]])
def test_saved_projection_cli_cannot_backdate_or_guess_filing(monkeypatch, capsys, extra):
    from nexus.ops import openai_local

    monkeypatch.setattr(openai_local, "local_settings", lambda *a, **k: object())
    argv = ["nexus-openai-local", "project-sec-facts"]
    if extra:
        argv += ["--filing-id", "00000000-0000-4000-8000-000000000001", *extra]
    monkeypatch.setattr("sys.argv", argv)
    assert openai_local.main() == 1
    assert json.loads(capsys.readouterr().out)["code"] == "SEC_FACT_PROJECTION_ARGUMENTS_INVALID"


def test_refresh_entrypoint_reports_missing_contact_without_reading_key(
    tmp_path,
    monkeypatch,
    capsys,
):
    from nexus.ops.openai_local import main

    (tmp_path / "engine").mkdir()
    (tmp_path / "engine/pyproject.toml").write_text("")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("SEC_CONTACT", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "not a valid model key")
    monkeypatch.setattr(
        "sys.argv",
        [
            "nexus-openai-local",
            "refresh-research",
            "--instrument-id",
            "0198d500-1000-7000-8000-000000009001",
        ],
    )
    assert main() == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["code"] == "SEC_CONTACT_REQUIRED"
    assert payload["execution_locked"] is True


@pytest.mark.parametrize("action", ["refresh-research", "refresh-fund", "status"])
def test_disclosure_form_cannot_change_unrelated_command(action, tmp_path, monkeypatch, capsys):
    from nexus.ops.openai_local import main

    (tmp_path / "engine").mkdir()
    (tmp_path / "engine/pyproject.toml").write_text("")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["nexus-openai-local", action, "--form", "8-K"])
    assert main() == 1
    assert json.loads(capsys.readouterr().out)["code"] == "SEC_LOCAL_DISCLOSURE_FORM_INVALID"


def test_8k_cli_reaches_contact_guard_without_loading_model_key(tmp_path, monkeypatch, capsys):
    from nexus.ops.openai_local import main

    (tmp_path / "engine").mkdir()
    (tmp_path / "engine/pyproject.toml").write_text("")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("SEC_CONTACT", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "invalid key must not be loaded")
    monkeypatch.setattr(
        "sys.argv",
        [
            "nexus-openai-local",
            "refresh-disclosure",
            "--form",
            "8-K",
            "--instrument-id",
            "0198d500-1000-7000-8000-000000009001",
        ],
    )
    assert main() == 1
    assert json.loads(capsys.readouterr().out)["code"] == "SEC_CONTACT_REQUIRED"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["new", "current", "bad_capture", "wrong_issuer", "fetch_failed"])
async def test_financial_refresh_uses_verified_submissions_and_exact_missing_accession(
    monkeypatch, mode
):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock
    from uuid import UUID

    import httpx
    from nexus.ops import sec_local as sec

    now = datetime(2026, 12, 10, 15, tzinfo=UTC)
    iid, sid = UUID(int=1), UUID(int=2)
    filing = sec.SecMetadataFact(
        accession_number="0000000123-26-000001",
        form="10-Q",
        accepted_at=now - timedelta(hours=4),
        filed_at=now - timedelta(hours=15),
        primary_document="abc.htm",
    )
    capture = SimpleNamespace(
        index=SimpleNamespace(instrument_id=iid, received_at=now),
        metadata_entries=(filing, filing.model_copy(update={"form": "8-K", "accepted_at": now})),
        originals=(None, None, "submissions", None),
        issues=(),
    )
    factory = MagicMock()
    factory.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}
    session = factory.return_value.__aenter__.return_value
    session.scalar = AsyncMock(
        side_effect=[SimpleNamespace(id=sid, payload={}), sid if mode == "current" else None]
    )
    settings = SimpleNamespace(
        database_url="postgresql+asyncpg://localhost/test",
        object_store_endpoint="http://127.0.0.1:1",
    )
    monkeypatch.setattr(sec, "session_factory", lambda _: factory)
    monkeypatch.setattr(sec.DurableIndexCapture, "model_validate", lambda data: capture)
    checked = AsyncMock(
        return_value=(None, capture), side_effect=ValueError() if mode == "bad_capture" else None
    )
    monkeypatch.setattr(sec, "read_durable_index_capture", checked)
    monkeypatch.setattr(
        sec, "S3ProviderEvidenceStore", lambda *a, **kw: SimpleNamespace(put_if_absent=AsyncMock())
    )
    identity = sec.SecInstrumentIdentity(iid, "0000000123", "ABC", "XNAS", "USD")
    monkeypatch.setattr(sec, "_financial_identity", AsyncMock(return_value=identity))
    submissions = b'{"cik":123,"tickers":["ABC"],"exchanges":["Nasdaq"]}'
    if mode == "wrong_issuer":
        submissions = submissions.replace(b"123", b"456")
    raw = AsyncMock(return_value=submissions)
    monkeypatch.setattr(sec, "_original", raw)
    calls = []

    def respond(request):
        calls.append(str(request.url))
        return httpx.Response(503 if mode == "fetch_failed" else 200, json={"cik": 123})

    client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: client)
    collect = AsyncMock(return_value=(1, 0))
    monkeypatch.setattr(sec, "collect_sec_filings", collect)
    await sec.prepare_research_filings(
        settings, now=now, bindings={"ABC": iid}, contact="test@example.invalid"
    )
    await client.aclose()
    assert checked.await_count == int(mode != "current")
    assert calls == (
        []
        if mode in {"current", "bad_capture", "wrong_issuer"}
        else ["https://data.sec.gov/api/xbrl/companyfacts/CIK0000000123.json"]
    )
    if mode != "new":
        collect.assert_not_awaited()
        return
    raw.assert_awaited_once_with(checked.await_args.args[1], "submissions")
    collect.assert_awaited_once()
    args = collect.await_args.kwargs
    assert args["exact_accession"] == filing.accession_number
    assert args["saved_filed_at"] == filing.filed_at
    assert args["captured"][1] == sec.SecRawDocument(submissions, now)
    assert args["latest_only"] and args["client"] is None


@pytest.mark.parametrize(
    ("facts_scope", "submissions_day"),
    [
        ("1234567890", "2026/12/03"),
        ("0000320193", "2026/12/02"),
        ("0000320193", "2026/12/04"),
    ],
)
def test_saved_financial_archive_rejects_wrong_issuer_or_archive_day(facts_scope, submissions_day):
    from datetime import date

    from nexus.ops.sec_local import _saved_financial_archive_keys

    digest = "a" * 64
    base = "s3://fixture/provider/market/raw/sec"
    with pytest.raises(ValueError, match="SEC_SAVED_FILING_SCOPE_INVALID"):
        _saved_financial_archive_keys(
            f"{base}/2026/12/03/companyfacts-{facts_scope}/{digest}.json?versionId=v1",
            f"{base}/{submissions_day}/submissions-0000320193-0/{digest}.json?versionId=v2",
            prefix="provider/market",
            issuer="0000320193",
            today=date(2026, 12, 3),
        )


def test_saved_financial_filing_cli_never_loads_the_model_key(monkeypatch, capsys):
    from uuid import UUID

    from nexus.ops import openai_local, sec_local

    monkeypatch.chdir(Path(__file__).resolve().parents[4])
    capture_id = UUID(int=10)
    accession = "0000320193-25-000079"
    settings = object()

    def load(root, **kwargs):
        assert kwargs["load_model_key"] is False
        return settings

    async def import_filing(config, **kwargs):
        assert config is settings
        assert kwargs == {
            "capture_id": capture_id,
            "accession": accession,
            "company_facts_uri": "s3://frozen-facts",
            "submissions_uri": "s3://frozen-submissions",
        }
        return {"filings_created": 1, "model_requests": 0, "provider_requests": 0}

    monkeypatch.setattr(openai_local, "local_settings", load)
    monkeypatch.setattr(sec_local, "import_saved_sec_filing", import_filing)
    argv = [
        "nexus-openai-local",
        "import-saved-sec-filing",
        "--accession",
        accession,
        "--sec-financial-capture",
        str(capture_id),
        "--sec-companyfacts-uri",
        "s3://frozen-facts",
        "--sec-financial-submissions-uri",
        "s3://frozen-submissions",
    ]
    monkeypatch.setattr("sys.argv", argv)
    assert openai_local.main() == 0
    assert json.loads(capsys.readouterr().out)["provider_requests"] == 0
    monkeypatch.setattr("sys.argv", [*argv, "--as-of", "2026-01-01T00:00:00+00:00"])
    assert openai_local.main() == 1
    assert json.loads(capsys.readouterr().out)["code"] == "SEC_SAVED_FILING_ARGUMENTS_INVALID"
