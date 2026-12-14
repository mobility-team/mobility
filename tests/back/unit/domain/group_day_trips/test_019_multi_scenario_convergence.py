"""Check that shared search waits for stable flows in every scenario."""
from batch_test_support import resolve_for_test

from types import SimpleNamespace

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from mobility.trips.group_day_trips.core.multi_scenario import (
    InnerLoopConvergence,
    allocation_od_mode_flows,
    flow_change_breakdown,
    flow_change_index,
    normalized_base_gap_change,
    represented_od_mode_flows,
)
from mobility.trips.group_day_trips.core.parameters import GroupDayTripsParameters
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.plans.plan_updater import CandidatePlanEvaluation, PlanUpdater
from mobility.trips.group_day_trips.plans.plan_ids import PLAN_KEY_COLS
from mobility.trips.group_day_trips.plans.compact_candidate_steps import (
    CompactCandidateSteps, MEMBERSHIP_COLUMNS, STEP_COLUMNS,
)
from mobility.trips.group_day_trips.core.run import RunTableAsset
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.resolver import asset_resolution_context


def test_infeasible_candidate_counts_group_shared_plans_by_content():
    """Count a plan once even when several demand groups use it."""
    candidates = pl.DataFrame({
        "demand_group_id": [1, 2, 3], "demand_subgroup_id": [0, 0, 0],
        "activity_seq_id": [1, 1, 1], "time_seq_id": [1, 1, 1],
        "dest_seq_id": [1, 1, 2], "mode_seq_id": [1, 1, 1],
        "seq_step_index": [1, 1, 1], "activity": ["work", "work", "work"],
        "duration_per_pers": [8.0, 8.0, 8.0], "departure_time": [8.0, 8.0, 8.0],
        "arrival_time": [9.0, 9.0, 9.0], "next_departure_time": [17.0, 17.0, 17.0],
        "from": [1, 1, 1], "to": [2, 2, 3], "mode": ["car", "car", "car"],
    })
    details = candidates.select(PLAN_KEY_COLS).with_columns(
        missing_cost_row_count=pl.Series([1, 0, 0]),
        invalid_cost_row_count=pl.Series([0, 0, 1]),
    )

    assert PooledRunAsset._count_infeasible_candidates(details, candidates) == (2, 1, 1)
    assert PooledRunAsset._count_infeasible_candidates(details.head(0), candidates) == (0, 0, 0)

    rows = candidates.with_columns(
        country=pl.lit("fr"), csp=pl.lit("worker"), iteration=pl.lit(1),
        first_seen_iteration=pl.lit(1), last_seen_iteration=pl.lit(1),
        last_active_iteration=pl.lit(1),
    )
    compact = CompactCandidateSteps(
        rows.select(STEP_COLUMNS).unique(), rows.select(MEMBERSHIP_COLUMNS).unique(), tuple(rows.columns),
    )
    assert PooledRunAsset._count_infeasible_candidates(details, compact) == (2, 1, 1)


def test_inner_convergence_requires_consecutive_passes_from_every_scenario():
    """Reset the pass count when either scenario changes too much."""
    convergence = InnerLoopConvergence(
        flow_tolerance=0.01,
        base_gap_tolerance=0.01,
        required_consecutive_passes=2,
    )
    flows = pl.DataFrame({"from": [1], "to": [2], "mode": ["car"], "volume": [10.0]})
    scenarios = {0: flows, 1: flows}
    population = {0: 100.0, 1: 100.0}

    first = convergence.evaluate(scenarios, population, base_scenario=0)
    assert first.flow_changes[0] is None
    assert not first.converged
    assert convergence.evaluate(scenarios, population, base_scenario=0).consecutive_passes == 1

    scenarios[1] = flows.with_columns(volume=pl.lit(20.0))
    changed = convergence.evaluate(scenarios, population, base_scenario=0)
    assert changed.consecutive_passes == 0
    assert not changed.converged
    assert not convergence.evaluate(scenarios, population, base_scenario=0).converged
    assert convergence.evaluate(scenarios, population, base_scenario=0).converged


def test_base_gap_change_ignores_equal_changes_in_both_scenarios():
    """A common flow change leaves the scenario-to-base difference unchanged."""
    previous = pl.DataFrame({"from": [1], "to": [2], "mode": ["car"], "volume": [10.0]})
    current = previous.with_columns(volume=pl.lit(20.0))

    assert normalized_base_gap_change(previous, previous, current, current, 100.0) == 0.0


def test_flow_change_index_accounts_for_non_overlapping_flows():
    flows = pl.DataFrame({"from": [1, 2], "to": [2, 3], "mode": ["car", "walk"],
                          "activity": ["work", "home"], "volume": [100.0, 50.0]})
    changed = pl.DataFrame({"from": [1, 4], "to": [2, 5], "mode": ["car", "walk"],
                            "activity": ["work", "home"], "volume": [50.0, 50.0]})
    assert flow_change_index(flows, flows.reverse()) == 0.0
    assert flow_change_index(flows, changed) == pytest.approx(150 / 250)
    assert flow_change_index(changed, flows) == pytest.approx(150 / 250)
    assert flow_change_index(flows.clear(), flows.clear()) == 0.0
    assert flow_change_index(flows, flows.clear()) == 1.0
    modes = {row["category"]: row for row in flow_change_breakdown(flows, changed, "mode")}
    assert modes["car"]["trips"] == 50.0
    assert modes["car"]["flow_change_index"] == pytest.approx(1 / 3)
    assert modes["walk"]["flow_change_index"] == 1.0
    first = flow_change_breakdown(None, flows, "activity")
    assert all(row["flow_change_index"] is None for row in first)


def test_inner_flow_reduction_matches_expanded_steps():
    """Count repeated trips and demand groups without expanding wide steps."""
    allocation = pl.DataFrame({
        "plan_id": [1, 2, 0],
        "demand_group_id": [1, 2, 1], "demand_subgroup_id": [0, 0, 0],
        "activity_seq_id": [1, 1, 0], "time_seq_id": [1, 1, 0],
        "dest_seq_id": [1, 1, 0], "mode_seq_id": [1, 1, 0],
        "n_persons": [2.5, 4.5, 10.0],
    })
    steps = pl.DataFrame({
        "plan_id": [1, 1, 2, 2],
        "demand_group_id": [1, 1, 2, 2], "demand_subgroup_id": [0, 0, 0, 0],
        "activity_seq_id": [1, 1, 1, 1], "time_seq_id": [1, 1, 1, 1],
        "dest_seq_id": [1, 1, 1, 1], "mode_seq_id": [1, 1, 1, 1],
        "from": [10, 10, 10, 20], "to": [20, 20, 20, 10],
        "mode": ["car", "car", "car", "walk"], "activity": ["work", "work", "work", "home"],
    })
    expanded = allocation.join(steps, on=PLAN_KEY_COLS, how="left")

    assert_frame_equal(
        allocation_od_mode_flows(allocation, steps.lazy()),
        represented_od_mode_flows(expanded),
    )
    assert_frame_equal(
        allocation_od_mode_flows(allocation, steps.lazy(), include_activity=True),
        represented_od_mode_flows(expanded, include_activity=True),
    )


def test_inner_flows_do_not_depend_on_row_order():
    """Small contributions must not disappear when plans arrive in another order."""
    steps = pl.DataFrame({
        "plan_id": [1, 2, 3],
        "demand_group_id": [1, 2, 3], "demand_subgroup_id": [0, 0, 0],
        "activity_seq_id": [1, 1, 1], "time_seq_id": [1, 1, 1],
        "dest_seq_id": [1, 1, 1], "mode_seq_id": [1, 1, 1],
        "from": [10, 10, 10], "to": [20, 20, 20], "mode": ["car"] * 3,
        "n_persons": [1.0, 2**-53, 2**-53],
    })
    allocation = steps.select(["plan_id"] + PLAN_KEY_COLS + ["n_persons"])
    choices = steps.drop("n_persons")
    forward = represented_od_mode_flows(steps)
    assert_frame_equal(forward, represented_od_mode_flows(steps.reverse()))
    assert_frame_equal(forward, allocation_od_mode_flows(allocation.reverse(), choices.lazy()))
    assert forward["volume"].item() == 1.0 + 2**-52


def test_inner_flows_reuse_shared_steps_without_changing_sums():
    allocation = pl.DataFrame({"plan_id": [1, 2, 3, 0], "mode_seq_id": [1, 1, 1, 0],
                               "n_persons": [1.0, 2**-53, 2**-53, 20.0]})
    references = pl.DataFrame({"plan_id": [1, 2, 3], "_timing_plan": [7, 7, 7]})
    physical = pl.DataFrame({"_timing_plan": [7, 7], "from": [10, 20], "to": [20, 10],
                            "mode": ["car", "walk"], "activity": ["work", "home"]})
    expanded = references.join(physical, on="_timing_plan").drop("_timing_plan")
    for include_activity in (False, True):
        expected = allocation_od_mode_flows(allocation, expanded, include_activity=include_activity)
        actual = allocation_od_mode_flows(allocation, expanded, include_activity=include_activity,
                                          shared_plan_ids=references, shared_steps=physical)
        assert_frame_equal(actual, expected, check_exact=True)


def test_low_effort_defaults_keep_a_finite_inner_limit():
    """Keep the intended sampling defaults and reject an empty inner loop."""
    parameters = GroupDayTripsParameters()
    assert parameters.destination_sequences.k_destination_sequences == 1
    assert parameters.adaptive_search.max_search_batches == 3

    with pytest.raises(ValueError):
        GroupDayTripsParameters(adaptive_search={"max_search_batches": 0})


def test_inner_allocation_preserves_plan_ids_for_the_behavior_update(monkeypatch):
    """Keep stable plan ids and conserve the represented population."""
    utilities = pl.DataFrame({
        "plan_id": [11, 12, 13],
        "demand_group_id": [1, 1, 1],
        "demand_subgroup_id": [0, 0, 0],
        "activity_seq_id": [1, 1, 1],
        "time_seq_id": [1, 1, 1],
        "dest_seq_id": [1, 1, 1],
        "mode_seq_id": [1, 2, 3],
        "utility": [0.0, 0.0, 100.0],
        "is_feasible": [True, True, False],
    })
    evaluation = CandidatePlanEvaluation(pl.DataFrame(), pl.DataFrame(), utilities, pl.DataFrame())
    demand = pl.DataFrame({"demand_group_id": [1], "demand_subgroup_id": [0], "n_persons": [100.0]})
    updater = PlanUpdater()
    monkeypatch.setattr(updater, "get_current_plan_steps", lambda allocation, steps: pl.DataFrame())

    allocation, _ = updater.estimate_mnl_allocation(evaluation, demand, logit_scale=1.0)

    assert sorted(allocation["plan_id"].to_list()) == [11, 12]
    assert allocation["n_persons"].to_list() == pytest.approx([50.0, 50.0])


@pytest.mark.parametrize("table_name", ["plan_steps", "costs", "iteration_metrics", "adaptive_search_diagnostics"])
def test_coordinated_result_tables_keep_separate_scenario_cache_entries(monkeypatch, table_name):
    """Sharing a simulation must not mix scenario or sensitivity-case rows."""
    coordinator = InMemoryAsset({"cohort": "shared"})
    costs = InMemoryAsset({"costs": "shared"})
    runs = [
        SimpleNamespace(
            scenario=scenario,
            sensitivity_case=case,
            replication=0,
            run_context=InMemoryAsset({"name": "shared-context"}),
            pooled_run_key=index,
            pooled_run=coordinator,
            iteration_transport_cost_assets=[costs],
        )
        for index, (scenario, case) in enumerate([
            ("default", None), ("project", None),
            ("default", "changed"), ("project", "changed"),
        ])
    ]
    tables = [RunTableAsset(run, table_name=table_name) for run in runs]
    monkeypatch.setattr(
        RunTableAsset,
        "create_and_get_asset",
        lambda table: pl.DataFrame({"value": [table.run.pooled_run_key]}),
    )

    with asset_resolution_context():
        assert [resolve_for_test(table)["value"].item() for table in tables] == [0, 1, 2, 3]


@pytest.mark.parametrize("manifest_ready,ready_scenarios", [(False, 2), (True, 1), (True, 2)])
def test_checkpoint_resume_requires_the_complete_scenario_cohort(
    tmp_path, manifest_ready, ready_scenarios, monkeypatch
):
    """Resume every scenario together, or clear every checkpoint loader."""
    parameters = GroupDayTripsParameters(outputs={"checkpoint_each_step": True})
    runs = {
        run_key: SimpleNamespace(
            parameters=parameters,
            scenario=scenario,
            sensitivity_case_id="default",
            replication=1,
            run_context=InMemoryAsset({"name": scenario}),
            iterations=SimpleNamespace(
                run_inputs_hash=scenario,
                checkpoint_hash_for_step=lambda step, scenario=scenario: scenario,
                checkpoint_directories={},
                base_folder=tmp_path,
                read_diagnostic=lambda step: {"step": step},
                iteration=lambda step, key=run_key: SimpleNamespace(
                    checkpoint_assets=lambda: {"state": SimpleNamespace(
                        is_update_needed=lambda: key >= ready_scenarios,
                    )},
                    load_state=lambda: None,
                ),
            ),
            iteration_state_assets=[SimpleNamespace(iteration=1, resume_checkpoint_loader=None, transition_events_asset=None)],
        )
        for run_key, scenario in enumerate(["default", "project"])
    }
    coordinator = PooledRunAsset(runs)
    # A cohort marker is written only after both scenario states are saved.
    if manifest_ready:
        coordinator._begin_checkpoint_stage(1)
        coordinator._write_checkpoint_manifest(1, mnl_flows={key: pl.DataFrame() for key in runs})
    coordinator._prepare_checkpoint_resume()

    for run in runs.values():
        loader = run.iteration_state_assets[0].resume_checkpoint_loader
        assert (loader is not None) == (manifest_ready and ready_scenarios == 2)
