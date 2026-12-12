"""A frozen SEC event needs its exact document inventory and every declared text body."""

import json
from datetime import UTC, datetime
from hashlib import sha256

import pytest
from nexus.research.sec_disclosure_index import SecIndexEntry

AT = datetime(2026, 10, 9, 14, tzinfo=UTC)
ACCESSION = "0000123456-26-000002"
BASE = "https://www.sec.gov/Archives/edgar/data/123456/000012345626000002/"


def source(form="8-K"):
    entry = SecIndexEntry(
        accession_number=ACCESSION,
        form=form,
        accepted_at=AT,
        filed_at=AT.replace(hour=0),
        primary_document="main.htm",
    )
    raw = {
        "main.htm": b"<p>Item 2.02. Quarterly operating results are furnished.</p>",
        "ex99.htm": b"<p>Unaudited results: revenue USD 100 million for the quarter.</p>",
        "ex992.htm": (
            b"<p>Additional reconciliation: GAAP and non GAAP use different definitions.</p>"
        ),
    }
    rows = "".join(
        f'<tr><td>{n}</td><td>Report</td><td><a href="{BASE}{name}">{name}</a></td>'
        f"<td>{kind}</td><td>{len(raw[name])}</td></tr>"
        for n, (name, kind) in enumerate(
            (("main.htm", form), ("ex99.htm", "EX-99.1"), ("ex992.htm", "EX-99.2")), 1
        )
    )
    inventory = (
        '<table class="tableFile" summary="Document Format Files">'
        "<tr><th>Seq</th><th>Description</th><th>Document</th><th>Type</th><th>Size</th></tr>"
        + rows
        + "</table>"
    ).encode()
    return entry, inventory, raw


def receipt(raw, url, at=AT):
    return json.dumps(
        dict(
            source_url=url,
            received_at=at.isoformat(),
            sha256=sha256(raw).hexdigest(),
            byte_length=len(raw),
            http_status=200,
        )
    ).encode()


def test_text_reuse_requires_exact_submission_and_fresh_receipt(monkeypatch):
    from contextvars import copy_context
    from datetime import timedelta

    from nexus.monitoring import filing_content, filing_transport
    from unit.monitoring.test_filing_transport import bundle

    entry, _, _ = source()
    original, raw, _ = bundle()
    kwargs = dict(
        entry=entry,
        issuer_cik="0000123456",
        filename="ex99.htm",
        kind="EX-99.1",
        size=len(raw),
        raw=raw,
        receipt=receipt(raw, BASE + "ex99.htm"),
        now=AT,
        submission=(original, receipt(original, BASE + ACCESSION + ".txt")),
    )
    parse = filing_transport.prove_document
    calls = []

    def observed(*args, **options):
        calls.append(options["filename"])
        return parse(*args, **options)

    monkeypatch.setattr(filing_transport, "prove_document", observed)

    def verify(**changes):
        return filing_content.verify_text_document(**(kwargs | changes))

    with filing_content.filing_text_parse_scope():
        expected = verify()
        assert verify() == expected and len(calls) == 1
        inherited = copy_context()
        for changes in (
            {"now": AT - timedelta(seconds=1)},
            {"receipt": receipt(raw, BASE + "other.htm")},
            {"entry": entry.model_copy(update={"accepted_at": AT + timedelta(seconds=1)})},
        ):
            with pytest.raises(ValueError):
                verify(**changes)
        assert len(calls) == 1
        changed = raw.replace(b"revenue", b"results")
        for changes in (
            {"submission": (b"invalid", b"")},
            {"raw": changed, "receipt": receipt(changed, BASE + "ex99.htm")},
            {"size": len(raw) + 1},
            {"kind": "EX-99.2"},
            {"filename": "other.htm", "receipt": receipt(raw, BASE + "other.htm")},
            {"entry": entry.model_copy(update={"form": "8-K/A"})},
            {"issuer_cik": "0000123457"},
        ):
            with pytest.raises(ValueError, match="SEC_MONITOR_DOCUMENT_SIZE_INVALID"):
                verify(**changes)
        assert verify() == expected
    count = len(calls)
    assert inherited.run(verify) == expected
    with filing_content.filing_text_parse_scope():
        assert verify() == expected
    assert len(calls) == count + 2


def test_warm_bodies_do_not_replace_submission_receipt():
    from nexus.monitoring.filing_content import filing_text_parse_scope, verify_filing_documents
    from unit.monitoring.test_filing_originals import package

    entry, inventory, raw = source()
    _, originals = package()
    submission = originals[ACCESSION + ".txt"]
    inputs = dict(
        entry=entry,
        issuer_cik="0000123456",
        inventory=(inventory, receipt(inventory, BASE + ACCESSION + "-index.html")),
        documents={name: originals[name] for name in raw},
        now=AT,
    )
    with filing_text_parse_scope():
        assert len(verify_filing_documents(**inputs, submission=submission)) == 3
        wrong = receipt(submission[0], BASE + "other.txt")
        with pytest.raises(ValueError, match="SEC_MONITOR_ORIGINAL_INVALID"):
            verify_filing_documents(**inputs, submission=(submission[0], wrong))


@pytest.mark.parametrize("form", ["8-K", "8-K/A"])
def test_exact_filing_retains_both_exhibits_and_never_infers_accounting_revision(form):
    from nexus.monitoring.filing_content import verify_filing_documents

    entry, inventory, raw = source(form)
    package = verify_filing_documents(
        entry=entry,
        issuer_cik="0000123456",
        inventory=(inventory, receipt(inventory, BASE + ACCESSION + "-index.html")),
        documents={name: (body, receipt(body, BASE + name)) for name, body in raw.items()},
        now=AT,
    )
    assert [row.filename for row in package] == ["main.htm", "ex99.htm", "ex992.htm"]
    assert package[2].document_type == "EX-99.2"
    assert "different definitions" in package[2].text
    assert all(not row.truncated for row in package)


@pytest.mark.parametrize(
    "damage",
    [
        "missing",
        "extra",
        "wrong_hash",
        "future",
        "wrong_path",
        "wrong_form",
        "duplicate",
        "truncated",
    ],
)
def test_filing_inventory_cannot_be_satisfied_by_wrong_or_partial_bodies(damage):
    from nexus.monitoring.filing_content import verify_filing_documents

    entry, inventory, raw = source()
    documents = {name: (body, receipt(body, BASE + name)) for name, body in raw.items()}
    if damage == "missing":
        del documents["ex992.htm"]
    elif damage == "extra":
        documents["extra.htm"] = documents["ex99.htm"]
    elif damage == "wrong_hash":
        documents["ex99.htm"] = (b"wrong original", documents["ex99.htm"][1])
    elif damage == "future":
        from datetime import timedelta

        documents["ex99.htm"] = (
            raw["ex99.htm"],
            receipt(raw["ex99.htm"], BASE + "ex99.htm", AT + timedelta(seconds=1)),
        )
    elif damage == "wrong_path":
        inventory = inventory.replace(b"/data/123456/", b"/data/654321/")
    elif damage == "wrong_form":
        inventory = inventory.replace(b">8-K<", b">8-K/A<")
    elif damage == "duplicate":
        inventory = inventory.replace(
            b"</table>",
            inventory[inventory.index(b"<tr><td>") : inventory.index(b"</table>")] + b"</table>",
        )
    elif damage == "truncated":
        body = b"<p>" + b"x" * 33000 + b"</p>"
        inventory = inventory.replace(
            str(len(raw["ex99.htm"])).encode() + b"</td>", str(len(body)).encode() + b"</td>"
        )
        documents["ex99.htm"] = (body, receipt(body, BASE + "ex99.htm"))
    with pytest.raises(ValueError, match="SEC_MONITOR_"):
        verify_filing_documents(
            entry=entry,
            issuer_cik="0000123456",
            inventory=(inventory, receipt(inventory, BASE + ACCESSION + "-index.html")),
            documents=documents,
            now=AT,
        )


def test_unclosed_last_inventory_row_never_silently_omits_declared_exhibit():
    from nexus.monitoring.filing_content import document_inventory

    entry, inventory, _ = source()
    inventory = inventory.rsplit(b"</tr>", 1)[0] + b"</table>"
    with pytest.raises(ValueError, match="SEC_MONITOR_INVENTORY_INVALID"):
        document_inventory(inventory, entry=entry, issuer_cik="0000123456")


def test_inventory_received_before_filing_is_not_a_complete_document_set():
    from datetime import timedelta

    from nexus.monitoring.filing_content import verify_filing_documents

    entry, inventory, raw = source()
    with pytest.raises(ValueError, match="SEC_MONITOR_DOCUMENT_TIME_INVALID"):
        verify_filing_documents(
            entry=entry,
            issuer_cik="0000123456",
            inventory=(
                inventory,
                receipt(inventory, BASE + ACCESSION + "-index.html", AT - timedelta(seconds=1)),
            ),
            documents={name: (body, receipt(body, BASE + name)) for name, body in raw.items()},
            now=AT,
        )


def test_normal_cli_preserves_fixed_content_gap_without_raw_error(monkeypatch, tmp_path, capsys):
    from nexus.ops import research_monitor as command

    monkeypatch.setattr(command, "_validate_local_env", lambda root, path: path)
    monkeypatch.setattr(command, "load_agent_paper_service_environment", lambda *a, **k: {})

    async def blocked(environment, args):
        raise ValueError("SEC_MONITOR_ATTACHMENT_UNSUPPORTED")

    monkeypatch.setattr(command, "run_configured", blocked)
    assert (
        command.main(
            [
                "--repo-root",
                str(tmp_path),
                "import-content",
                "--index-snapshot-id",
                "01000000-0000-7000-8000-000000000001",
                "--accession",
                ACCESSION,
                "--archive-dir",
                str(tmp_path),
            ]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["error_code"] == "SEC_MONITOR_ATTACHMENT_UNSUPPORTED"


def test_nontext_declared_exhibit_is_explicitly_unsupported_and_never_omitted():
    from nexus.monitoring.filing_content import document_inventory

    entry, inventory, _ = source()
    inventory = inventory.replace(b"ex992.htm", b"ex992.pdf")
    with pytest.raises(ValueError, match="SEC_MONITOR_ATTACHMENT_UNSUPPORTED"):
        document_inventory(inventory, entry=entry, issuer_cik="0000123456")


def sec_display_inventory(*, zip_summary=False):
    entry, inventory, raw = source()
    inventory = inventory.replace(
        f'<a href="{BASE}main.htm">main.htm</a>'.encode(),
        (
            b'<a href="/ix?doc=/Archives/edgar/data/123456/000012345626000002/main.htm">'
            b'main.htm</a> <span class="xbrlviewer">iXBRL</span>'
        ),
    )
    summary = (
        "<tr><td>&nbsp;</td><td>Complete submission text file</td>"
        f'<td><a href="{BASE}{ACCESSION}.txt">{ACCESSION}.txt</a></td>'
        "<td>&nbsp;</td><td>1000</td></tr>"
    ).encode()
    if zip_summary:
        summary += (
            "<tr><td>&nbsp;</td><td>Complete submission files archive</td>"
            f'<td><a href="{BASE}{ACCESSION}.zip">{ACCESSION}.zip</a></td>'
            "<td>&nbsp;</td><td>2000</td></tr>"
        ).encode()
    return entry, inventory.replace(b"</table>", summary + b"</table>"), raw


@pytest.mark.parametrize("zip_summary", [False, True])
def test_real_sec_inline_label_and_exact_submission_summary_are_not_extra_attachments(zip_summary):
    from nexus.monitoring.filing_content import document_inventory

    entry, inventory, raw = sec_display_inventory(zip_summary=zip_summary)
    rows = document_inventory(inventory, entry=entry, issuer_cik="0000123456")
    assert [x[0] for x in rows] == list(raw)


@pytest.mark.parametrize(
    "damage",
    [
        "tail",
        "anchor",
        "wrong_accession",
        "wrong_issuer",
        "blank_seq",
        "duplicate_summary",
        "graphic",
    ],
)
def test_sec_display_rows_do_not_relax_link_identity_or_attachment_contract(damage):
    from nexus.monitoring.filing_content import document_inventory

    entry, inventory, _ = sec_display_inventory()
    if damage == "tail":
        inventory = inventory.replace(b"iXBRL</span>", b"iXBRL arbitrary</span>")
    elif damage == "anchor":
        inventory = inventory.replace(b">main.htm</a>", b">wrong.htm</a>")
    elif damage == "wrong_accession":
        inventory = inventory.replace((ACCESSION + ".txt").encode(), b"0000123456-26-999999.txt")
    elif damage == "wrong_issuer":
        inventory = inventory.replace(
            (BASE + ACCESSION + ".txt").encode(),
            (BASE.replace("123456/", "654321/") + ACCESSION + ".txt").encode(),
        )
    elif damage == "blank_seq":
        inventory = inventory.replace(b"<td>2</td>", b"<td>&nbsp;</td>")
    elif damage == "duplicate_summary":
        summary = inventory[inventory.index(b"<tr><td>&nbsp;") : inventory.index(b"</table>")]
        inventory = inventory.replace(b"</table>", summary + b"</table>")
    elif damage == "graphic":
        inventory = inventory.replace(
            b"</table>",
            b'<tr><td>7</td><td>Logo</td><td><a href="logo.jpg">logo.jpg</a></td>'
            b"<td>GRAPHIC</td><td>100</td></tr></table>",
        )
    with pytest.raises(ValueError):
        document_inventory(inventory, entry=entry, issuer_cik="0000123456")


@pytest.mark.parametrize("damage", ["wrong_directory", "wrong_anchor", "reordered", "duplicate"])
def test_sec_zip_summary_requires_the_exact_link_and_final_position(damage):
    from nexus.monitoring.filing_content import document_inventory

    entry, inventory, _ = sec_display_inventory(zip_summary=True)
    if damage == "wrong_directory":
        inventory = inventory.replace(
            (BASE + ACCESSION + ".zip").encode(),
            (BASE.replace("123456/", "654321/") + ACCESSION + ".zip").encode(),
        )
    elif damage == "wrong_anchor":
        inventory = inventory.replace(f">{ACCESSION}.zip</a>".encode(), b">another.zip</a>")
    else:
        text_start = inventory.index(b"<tr><td>&nbsp;</td><td>Complete submission text file")
        zip_start = inventory.index(b"<tr><td>&nbsp;</td><td>Complete submission files archive")
        end = inventory.index(b"</table>")
        if damage == "reordered":
            inventory = (
                inventory[:text_start]
                + inventory[zip_start:end]
                + inventory[text_start:zip_start]
                + inventory[end:]
            )
        else:
            inventory = inventory[:end] + inventory[zip_start:]
    with pytest.raises(ValueError, match="SEC_MONITOR_INVENTORY_INVALID"):
        document_inventory(inventory, entry=entry, issuer_cik="0000123456")


def test_submission_aggregate_size_is_not_a_new_document_capacity_limit():
    from nexus.monitoring.filing_content import document_inventory

    entry, inventory, raw = sec_display_inventory()
    inventory = inventory.replace(b"<td>1000</td>", b"<td>9999999</td>")
    assert len(document_inventory(inventory, entry=entry, issuer_cik="0000123456")) == len(raw)
