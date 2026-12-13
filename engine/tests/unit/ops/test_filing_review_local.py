"""Normal review preparation cannot accept a reviewer or issue content authority."""

import pytest
from nexus.ops.research_monitor import parser


@pytest.mark.asyncio
async def test_unconfigured_export_cannot_connect_or_write(tmp_path, monkeypatch):
    from uuid import UUID

    from nexus.ops import filing_review_local
    from nexus.settings import EngineSettings

    def forbidden(*args):
        raise AssertionError("unconfigured export reached database")

    monkeypatch.setattr(filing_review_local, "session_factory", forbidden)
    output = tmp_path / "review"
    with pytest.raises(ValueError, match="MONITOR_ACCOUNT_UNCONFIGURED"):
        await filing_review_local.prepare_review_material(
            EngineSettings(),
            snapshot_id=UUID(int=1),
            output_dir=output,
        )
    assert not output.exists()


def test_review_prepare_is_a_fixed_source_export_without_authority_options(tmp_path):
    args = parser().parse_args(
        [
            "prepare-content-review",
            "--snapshot-id",
            "00000000-0000-0000-0000-000000000001",
            "--output-dir",
            str(tmp_path / "review"),
        ]
    )
    assert args.output_dir == tmp_path / "review"
    for option in ("--reviewer", "--qualified", "--operator-confirmed", "--account-id"):
        with pytest.raises(SystemExit):
            parser().parse_args(
                [
                    "prepare-content-review",
                    "--snapshot-id",
                    str(args.snapshot_id),
                    "--output-dir",
                    str(args.output_dir),
                    option,
                    "x",
                ]
            )


def test_local_review_schema_support_is_checked_for_each_release():
    from nexus.monitoring.filing_material import REVIEW_MATERIAL_SCHEMA_REVISIONS
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    # A migration must trigger a compatibility review before enabling this reader.
    assert CURRENT_MIGRATION_HEAD in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert "0134_sec_foundation" in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert "0146_sec_handset_receipt" in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert "0152_sec_saved_bucket_index" in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert "0153_routine_shared_sol_owner" in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert "0154_sec_daily_filing_transport" in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert "0155_sec_manual_unknown_hold" in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert "9999_future_schema" not in REVIEW_MATERIAL_SCHEMA_REVISIONS
    assert CURRENT_MIGRATION_HEAD + "_unverified" not in REVIEW_MATERIAL_SCHEMA_REVISIONS
