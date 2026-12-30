"""Run unchanged Engine CI coverage in isolated, serial groups."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

# The previous merge-gate inventory, in its original order. Add new selectors here.
MERGE_SELECTORS = (
    "engine/tests/unit",
    "engine/tests/contract",
    "engine/tests/evals",
    "engine/tests/property",
    "engine/tests/test_health.py",
    "engine/tests/unit/ops/test_agent_paper_recovery_control.py",
    "engine/tests/integration/test_temporary_database_lifecycle.py",
    "engine/tests/integration/test_job_checkpoint.py",
    "engine/tests/integration/test_job_worker.py",
    "engine/tests/integration/test_portfolio_api.py",
    "engine/tests/integration/test_optimization_writer.py",
    "engine/tests/integration/test_formal_optimization_producer.py",
    "engine/tests/integration/test_scenario_spread_cost_authority_pg.py",
    "engine/tests/integration/test_scenario_selection_migration.py",
    "engine/tests/integration/test_fosun_identity_selection.py",
    "engine/tests/integration/test_fosun_instrument_discovery_storage.py",
    "engine/tests/integration/test_fosun_refresh_order_pg.py",
    "engine/tests/integration/test_fosun_security_classification_storage.py",
    "engine/tests/integration/test_fosun_security_classification_migration.py",
    "engine/tests/integration/test_fosun_push_local.py",
    "engine/tests/integration/test_market_database_series_pg.py",
    "engine/tests/integration/test_real_fixture_db_guard.py",
    "engine/tests/integration/test_risk_authority_pg.py",
    "engine/tests/integration/test_paper_idempotency_pg.py",
    "engine/tests/integration/test_paper_projection_pg.py",
    "engine/tests/integration/test_portfolio_proposal_pg.py",
    "engine/tests/integration/test_paper_target_activation_pg.py",
    "engine/tests/integration/test_portfolio_plan_continuation_pg.py",
    "engine/tests/integration/test_paper_db_guards.py",
    "engine/tests/integration/test_broker_simulation_reconciliation.py",
    "engine/tests/integration/test_agent_paper_cycle_migration.py",
    "engine/tests/integration/test_agent_paper_market_migration.py",
    "engine/tests/integration/test_agent_paper_decision_pg.py",
    "engine/tests/integration/test_agent_paper_cycle_pg.py",
    "engine/tests/integration/test_agent_paper_market_pg.py",
    "engine/tests/integration/test_fred_research_context.py",
    "engine/tests/integration/test_fred_generic_snapshot.py",
    "engine/tests/integration/test_agent_paper_cycle_e2e.py",
    "engine/tests/integration/test_partial_portfolio_closeout.py",
    "engine/tests/integration/test_historical_assessment_guards.py",
    "engine/tests/integration/test_portfolio_decision_e2e.py",
    "engine/tests/integration/test_portfolio_decision_admission_pg.py",
    "engine/tests/integration/test_manual_paper_api_pg.py",
    "engine/tests/integration/test_research_request_pg.py",
    "engine/tests/integration/test_independent_monitor_research_pg.py",
    "engine/tests/integration/test_research_two_flight_pg.py",
    "engine/tests/integration/test_manual_host_exit_pg.py",
    "engine/tests/integration/test_research_only_runtime.py",
    "engine/tests/integration/test_observation_identity.py",
    "engine/tests/integration/test_observation_identity_migration.py",
    "engine/tests/integration/test_manual_paper_job_binding_pg.py",
    "engine/tests/integration/test_synthesis_usage_acceptance_pg.py",
    "engine/tests/integration/test_prepared_disposition_send_pg.py",
    "engine/tests/integration/test_prepared_monitor_hold_pg.py",
    "engine/tests/integration/test_historical_sec_capture_scope_pg.py",
    "engine/tests/integration/test_synthesis_sdk_lifecycle_pg.py",
    "engine/tests/integration/test_synthesis_failure_facts_pg.py",
    "engine/tests/integration/test_observation_readback_pg.py",
    "engine/tests/integration/test_budgeted_single_sol_pg.py",
    "engine/tests/integration/test_budgeted_single_sol_lifecycle_pg.py",
    "engine/tests/integration/test_budgeted_unknown_readback_pg.py",
    "engine/tests/integration/test_formal_cycle_admission.py",
    "engine/tests/integration/test_single_sol_selection_pg.py",
    "engine/tests/integration/test_formal_synthesis_orphan_pg.py",
    "engine/tests/integration/test_formal_research_orphan_pg.py",
    "engine/tests/integration/test_research_orphan_seal_pg.py",
    "engine/tests/integration/test_candidate_multistock_path.py::test_v11_formal_synthesis_sdk_lifecycle",
    "engine/tests/integration/test_current_preparation_recovery_pg.py",
    "engine/tests/integration/test_durable_two_generation_pg.py"
    "::test_two_ordinary_ny_sessions_complete_native_settlement_and_successor[two-generations]",
    "engine/tests/integration/test_durable_two_generation_pg.py"
    "::test_two_ordinary_ny_sessions_complete_native_settlement_and_successor[natural-budget-protection]",
    "engine/tests/integration/test_durable_two_generation_pg.py"
    "::test_two_ordinary_ny_sessions_complete_native_settlement_and_successor[bound-event-daily-handoff]",
    "engine/tests/integration/test_durable_two_generation_pg.py"
    "::test_two_ordinary_ny_sessions_complete_native_settlement_and_successor[bound-event-with-legacy-gap]",
    "engine/tests/integration/test_durable_two_generation_pg.py"
    "::test_two_ordinary_ny_sessions_complete_native_settlement_and_successor[partition-capacity-fallback]",
    "engine/tests/integration/test_durable_foundation_daily_pg.py"
    "::test_unbound_foundation_normal_sol_daily_addressed_receipt[legacy_batch_gap]",
    "engine/tests/integration/test_agent_paper_identity_preparation.py",
    "engine/tests/integration/test_manual_paper_cycle_pg.py",
    "engine/tests/integration/test_manual_partial_history_seal_pg.py::test_explicit_manual_seal_retains_known_lower_bound_and_closes_unused_jobs",
    "engine/tests/integration/test_manual_partial_history_seal_pg.py::test_accepted_unknown_history_is_inspectable_without_business_writes",
    "engine/tests/integration/test_agent_paper_recovery_pg.py",
    "engine/tests/integration/test_manual_partial_history_seal_pg.py::test_v11_failed_research_seal_keeps_unknown_budget_and_allows_new_request",
    "engine/tests/integration/test_history_seal_preparation_scope_pg.py",
    "engine/tests/integration/test_manual_partial_history_seal_pg.py::test_identity_diagnostic_preserves_seal_transaction_rollback",
    "engine/tests/integration/test_sec_exhibit_import.py",
    "engine/tests/integration/test_sec_index_pg.py",
    "engine/tests/integration/test_sec_index_read_reuse_pg.py",
    "engine/tests/integration/test_candidate_multistock_path.py::test_v10_manual_entry_to_result",
    "engine/tests/integration/test_candidate_multistock_path.py::test_v10_manual_entry_failure_preserves_recovery_gates",
    "engine/tests/integration/test_candidate_multistock_path.py::test_v11_manual_entry_to_result",
    "engine/tests/integration/test_candidate_multistock_path.py::test_v11_manual_entry_failure_preserves_recovery_gates",
    "engine/tests/integration/test_candidate_multistock_path.py::test_v11_delayed_research_observation_keeps_session_boundary",
    "engine/tests/integration/test_capacity_rejection_pg.py",
    "engine/tests/integration/test_unknown_preparation_ack_pg.py",
    "engine/tests/integration/test_scheduled_unknown_acceptance_pg.py",
    "engine/tests/integration/test_formal_v10_runtime_admission.py",
    "engine/tests/integration/test_formal_v11_output_migration.py",
    "engine/tests/integration/test_formal_stage_registration.py",
    "engine/tests/integration/test_full_input_capacity_cycle.py::test_formal_v10_research_deadline_preserves_unknown_usage_and_closes_cycle",
    "engine/tests/integration/test_full_input_capacity_cycle.py::test_formal_v11_complete_pool_through_sdk",
    "engine/tests/integration/test_full_input_capacity_cycle.py::test_v11_preclaim_expiry_leaves_no_claim_attempt_output_or_sdk",
    "engine/tests/integration/test_full_input_capacity_cycle.py::test_formal_v11_deadline_keeps_late_result_unknown_and_closes_cycle",
    "engine/tests/integration/test_formal_resume_observation_clock.py",
    "engine/tests/integration/test_accounting_review_intake.py",
    "engine/tests/integration/test_accounting_adoption.py",
    "engine/tests/integration/test_budgeted_single_sol_admission_pg.py",
    "engine/tests/integration/test_budgeted_single_sol_constraints_pg.py",
    "engine/tests/integration/test_budgeted_single_sol_migration_pg.py",
    "engine/tests/integration/test_budgeted_single_sol_maintenance_pg.py",
    "engine/tests/integration/test_monitor_image_compat_pg.py",
    "engine/tests/integration/test_single_sol_request_pg.py",
    "engine/tests/integration/test_off_session_single_sol_pg.py",
    "engine/tests/integration/test_monitor_rollback_compat_pg.py",
    "engine/tests/integration/test_workbench_activity_pg.py",
    "engine/tests/integration/test_workbench_activity_boundaries_pg.py",
    "engine/tests/integration/test_workbench_research_summary_pg.py",
    "engine/tests/integration/test_workbench_read_service.py",
    "engine/tests/integration/test_formal_history_seal_pg.py",
    "engine/tests/integration/test_research_monitoring_pg.py",
    "engine/tests/integration/test_monitoring_readview_browser_pg.py",
    "engine/tests/integration/test_disclosure_monitoring_api_pg.py",
    "engine/tests/integration/test_research_monitoring_migration.py",
    "engine/tests/integration/test_monitoring_producer_pg.py",
    "engine/tests/integration/test_monitor_increment_pg.py",
    "engine/tests/integration/test_monitor_session_budget_pg.py",
    "engine/tests/integration/test_monitor_host_process_pg.py",
    "engine/tests/integration/test_monitor_pending_pg.py",
    "engine/tests/integration/test_monitor_daily_pending_pg.py",
    "engine/tests/integration/test_monitor_view_pg.py",
    "engine/tests/integration/test_monitor_price_windows_pg.py",
    "engine/tests/integration/test_monitor_hold_path_pg.py",
    "engine/tests/integration/test_monitor_kinds_pg.py",
    "engine/tests/integration/test_disclosure_context_pg.py",
    "engine/tests/integration/test_disclosure_producer_pg.py",
    "engine/tests/integration/test_disclosure_observations_pg.py",
    # New Platform suites use the two shorter lanes from main run 41178091403
    # (pg-c 958s, pg-f 1005s); existing selectors and boundaries stay in place.
    "engine/tests/integration/test_platform_producer_pg.py",
    "engine/tests/integration/test_compact_sol_binding_pg.py",
    "engine/tests/integration/test_compact_day_budget_pg.py",
    "engine/tests/integration/test_compact_sol_preparation_pg.py",
    "engine/tests/integration/test_compact_sol_lifecycle_pg.py",
    "engine/tests/integration/test_sol_profile_cli_pg.py",
    "engine/tests/integration/test_platform_funding_pg.py",
    "engine/tests/integration/test_formal_intraday_intent_pg.py",
    "engine/tests/integration/test_platform_stage_accounting_pg.py",
    "engine/tests/integration/test_platform_price_renewal_pg.py",
    "engine/tests/integration/test_platform_third_round_pg.py",
    "engine/tests/integration/test_platform_round_registry_pg.py",
    "engine/tests/integration/test_platform_medium_pg.py",
    "engine/tests/integration/test_platform_round_budget_pg.py",
    "engine/tests/integration/test_platform_stable_rounds_pg.py",
    "engine/tests/integration/test_platform_structured_schema_pg.py",
    "engine/tests/integration/test_platform_restore_pg.py",
    "engine/tests/integration/test_platform_settlement_read_fault_pg.py",
    "engine/tests/integration/test_monitor_batches_pg.py",
    "engine/tests/integration/test_bark_sec_permits_pg.py",
    "engine/tests/integration/test_bark_standing_permits_pg.py",
    "engine/tests/integration/test_schwab_alert_pg.py",
    "engine/tests/integration/test_fault_alert_pg.py",
    "engine/tests/integration/test_durable_sec_view_pg.py",
    "engine/tests/integration/test_sec_day_coverage_pg.py",
    "engine/tests/integration/test_single_sol_budget_pg.py",
    "engine/tests/integration/test_monitor_filing_content_pg.py",
    "engine/tests/integration/test_monitor_content_collector_pg.py",
    "engine/tests/integration/test_monitor_mixed_db_pg.py",
    "engine/tests/integration/test_monitor_event_receipts_pg.py",
    "engine/tests/integration/test_monitor_daily_events_pg.py",
    "engine/tests/integration/test_daily_v2_frozen_context_pg.py",
    "engine/tests/integration/test_daily_v2_historical_handoff_pg.py",
    "engine/tests/integration/test_daily_v2_readback_pg.py",
    "engine/tests/integration/test_daily_v2_capacity_pg.py",
    "engine/tests/integration/test_monitor_daily_v2_native_pg.py",
    "engine/tests/integration/test_monitor_mixed_increment_pg.py",
    "engine/tests/integration/test_sec_filing_collection_once_pg.py",
    "engine/tests/integration/test_routine_successor_pg.py",
    "engine/tests/integration/test_sdk_astra_budget_pg.py"
    "::test_budget_migration_round_trip_restores_guard_bodies",
    "engine/tests/integration/test_monitor_mixed_host_pg.py",
    "engine/tests/integration/test_monitor_batch_prepare_pg.py",
    "engine/tests/integration/test_monitor_market_prepare_pg.py",
    "engine/tests/integration/test_monitor_price_refresh_pg.py",
    "engine/tests/integration/test_monitor_disclosure_refresh_pg.py",
    "engine/tests/integration/test_monitor_idle_disclosure_pg.py",
    "engine/tests/integration/test_host_probe_pause_pg.py",
    "engine/tests/integration/test_durable_sec_observation_only_pg.py",
    "engine/tests/integration/test_manual_unknown_hold_pg.py",
    "engine/tests/integration/test_monitor_observation_tick_pg.py",
    "engine/tests/integration/test_monitor_daily_receipts_pg.py",
    "engine/tests/integration/test_monitor_frozen_members_pg.py",
    "engine/tests/integration/test_monitor_dispatch_pg.py",
    "engine/tests/integration/test_monitor_preclaim_pg.py",
    "engine/tests/integration/test_monitor_source_qualification_pg.py",
    "engine/tests/integration/test_monitor_reconciliation_pg.py",
    "engine/tests/integration/test_monitor_plan_replacement_pg.py",
    "engine/tests/integration/test_monitor_plan_clock_pg.py",
    "engine/tests/integration/test_monitor_receipt_competition_pg.py",
    "engine/tests/integration/test_comparison_closeout_pg.py",
    "engine/tests/integration/test_platform_execution_pg.py",
    "engine/tests/integration/test_platform_preparation_pg.py",
    "engine/tests/integration/test_monitor_validation_work_pg.py",
    "engine/tests/integration/test_research_monitor_notification_pg.py",
    "engine/tests/integration/test_monitor_single_delivery_pg.py",
    "engine/tests/integration/test_bark_outbox_pg.py",
    "engine/tests/integration/test_outbox.py",
    "engine/tests/integration/test_comparison_registration_pg.py",
    "engine/tests/integration/test_comparison_producer_pg.py",
    "engine/tests/integration/test_comparison_routes_pg.py",
    "engine/tests/integration/test_comparison_claim_pg.py",
    "engine/tests/integration/test_comparison_sequence_pg.py",
    "engine/tests/integration/test_comparison_execution_pg.py",
    "engine/tests/integration/test_comparison_preclaim_pg.py",
    "engine/tests/integration/test_http_stage_lifecycle_pg.py",
    "engine/tests/integration/test_research_occupancy_pg.py",
    "engine/tests/integration/test_research_known_held_pg.py",
    "engine/tests/integration/test_research_accounting_mutex_pg.py",
    "engine/tests/integration/test_agent_transaction_classifier_pg.py",
    "engine/tests/integration/test_research_public_accounting_fault_pg.py",
    "engine/tests/integration/test_research_stages_migration_pg.py",
    "engine/tests/integration/test_research_stages_runtime_pg.py",
    "engine/tests/integration/test_research_stages_public_pg.py",
    "engine/tests/integration/test_research_stages_dispatch_pg.py",
    "engine/tests/integration/test_research_unknown_closeout_pg.py",
    "engine/tests/integration/test_independent_unknown_acceptance_pg.py",
    "engine/tests/unit/ops/test_managed_exit_reconciliation_control.py",
)

# Run 52663153052 finished pg-f tests in 39m25s but timed out during cleanup.
# Shift the first four modules to pg-e and the last five to pg-g (both ~20m).
# Rebalance the seven existing lanes using all per-phase timings, retaining
# whole modules, the selector inventory and its order. Recheck these boundaries
# when the inventory grows; new modules must not silently overload the tail.
PG_SPLITS = (
    "engine/tests/integration/test_formal_cycle_admission.py",
    "engine/tests/integration/test_monitor_image_compat_pg.py",
    "engine/tests/integration/test_monitor_batches_pg.py",
    "engine/tests/integration/test_monitor_daily_v2_native_pg.py",
    "engine/tests/integration/test_monitor_disclosure_refresh_pg.py",
    "engine/tests/integration/test_monitor_reconciliation_pg.py",
)
MERGE_GROUPS = ("fast", "pg-a", "pg-b", "pg-c", "pg-d", "pg-e", "pg-f", "pg-g")


def selectors_for(group: str) -> tuple[str, ...]:
    boundaries = (5, *(MERGE_SELECTORS.index(path) for path in PG_SPLITS), len(MERGE_SELECTORS))
    return {
        "fast": MERGE_SELECTORS[:5],
        **{
            name: MERGE_SELECTORS[start:end]
            for name, start, end in zip(
                MERGE_GROUPS[1:], boundaries[:-1], boundaries[1:], strict=True
            )
        },
        "full": ("engine/tests",),
    }[group]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=(*MERGE_GROUPS, "full"))
    parser.add_argument("--collect-only", action="store_true")
    args = parser.parse_args()
    command = [sys.executable, "-m", "pytest", "-q", "--import-mode=importlib"]
    if args.group != "full":
        command += ["-m", "not performance"]
    command += ["--durations=30", "--durations-min=1"]
    command += ["-p", "scripts.ci.engine_test_progress"]
    if args.group == "fast":
        # The two subprocess-heavy control modules run whole in pg-a and pg-g.
        # Derive exclusions from those selectors so moving one back restores it.
        command.extend(
            f"--ignore={path}"
            for path in MERGE_SELECTORS[5:]
            if path.startswith("engine/tests/unit/")
        )
    if args.group.startswith("pg-"):
        command.append("-vv")
    if args.collect_only:
        command.append("--collect-only")
    else:
        command.append(f"--junitxml=test-results/engine-{args.group}.xml")
    command.extend(selectors_for(args.group))
    return subprocess.run(
        command, env={**os.environ, "ENGINE_TEST_GROUP": args.group}, check=False
    ).returncode


if __name__ == "__main__":
    raise SystemExit(main())
