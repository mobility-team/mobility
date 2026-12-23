import weakref

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from batch_test_support import resolve_for_test
from cohort_support import make_setup, _test_model, _test_run, _test_results
from mobility.runtime.assets.graph import asset_graph_key
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.resolver import asset_resolution_context, get_current_asset_resolver
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.core.pooled_run_result import current_pooled_run_result
from mobility.trips.group_day_trips.core.run import Run
from mobility.trips.group_day_trips.evaluation.iteration_metrics import IterationMetricsHistory
from mobility.trips.group_day_trips.plans.candidate_plan_steps import CandidatePlanStepsAsset
from mobility.trips.group_day_trips.plans.compact_candidate_steps import CompactCandidateSteps
from mobility.trips.group_day_trips.plans.plan_updater import PlanUpdater
from mobility.trips.group_day_trips.transitions.transition_schema import TRANSITION_EVENT_SCHEMA


@pytest.mark.usefixtures("internal_asset_execution")
def test_live_results_match_complete_cohort(test_data, monkeypatch, tmp_path):
    """Selected results must preserve the cohort's behavior and random path."""
    setup = make_setup(test_data, record_events=True)
    steps = []
    final_states = []
    advance = PooledRunAsset._advance_pooled_run_step
    finalize = PooledRunAsset._finalize_pooled_run
    expand = PlanUpdater.expand_context_evaluation
    compact = CompactCandidateSteps.from_frame
    expanded_evaluations = []
    compact_histories = []
    checked_compactions = []
    compacted_candidates = []

    def record_evaluation(updater, *args, **kwargs):
        if compact_histories:
            assert compact_histories[-1]() is None
        compact_evaluation = args[0]
        compact_histories.append(weakref.ref(compact_evaluation.candidate_plan_steps))
        candidate_steps = compact_evaluation.candidate_plan_steps
        if isinstance(candidate_steps, CompactCandidateSteps):
            candidate_steps = candidate_steps.lazy()
        expected_candidates = compact_evaluation.scoring_contexts.expand_step_rows(
            candidate_steps
        ).collect(engine="streaming")
        evaluation = expand(updater, *args, **kwargs)
        candidates = evaluation.candidate_plan_steps
        if isinstance(candidates, CompactCandidateSteps):
            candidates = candidates.lazy().collect(engine="streaming")
        candidate_keys = CandidatePlanStepsAsset.DEDUPE_COLUMNS
        assert_frame_equal(candidates.sort(candidate_keys), expected_candidates.sort(candidate_keys))
        expanded_evaluations.append(weakref.ref(evaluation))
        return evaluation

    def check_compaction(cls, frame, **kwargs):
        if expanded_evaluations:
            assert expanded_evaluations[-1]() is None
            checked_compactions.append(True)
        result = compact(frame, **kwargs)
        compacted_candidates.append(isinstance(result, CompactCandidateSteps))
        return result

    def record_step(coordinator, iteration, current_states, **kwargs):
        assets, states, search = advance(coordinator, iteration, current_states, **kwargs)
        steps.append((
            tuple(search["pool"].candidate_ids.iter_rows()),
            {key: (state.rng_state, state.current_plans.clone(), state.current_plan_steps.clone())
             for key, state in states.items()},
        ))
        return assets, states, search

    def record_final(coordinator, *args):
        if not final_states:
            resolver = get_current_asset_resolver()
            for member in coordinator.runs.values():
                previous = member.iteration_state_assets[0]
                assert asset_graph_key(previous) not in resolver.in_memory_values
                assert previous.coordinated_candidate_plan_steps is None
        result = finalize(coordinator, *args)
        final_states.append(result)
        return result

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", record_final)
    monkeypatch.setattr(PlanUpdater, "expand_context_evaluation", record_evaluation)
    monkeypatch.setattr(CompactCandidateSteps, "from_frame", classmethod(check_compaction))
    cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    run = _test_run(cohort, "weekday")
    results = _test_results(cohort)
    requests = {
        "trips": results.metrics.trip_count(by_variable="mode"),
        "filtered": results.metrics.trip_count(by_variable="mode", modes=["car"]),
        "per_person": results.metrics.trip_count(
            by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
        ),
        "gap": results.metrics.trip_count(by_variable="mode", reference=("scenario", "default")),
        "project_only": results.metrics.trip_count(by_variable="mode", scenarios=["project"]),
        "distance": results.metrics.travel_distance(by_variable="mode"),
        "time": results.metrics.travel_time(by_variable="mode", reference=("scenario", "default")),
        "cost": results.metrics.cost(by_variable="mode", modes=["car"]),
        "emissions": results.metrics.ghg_emissions(by_variable="mode"),
        "history": results.metrics.trip_count(by_variable="mode", steps="all"),
        "history_time": results.metrics.travel_time(by_variable="mode", steps=[1, 2]),
        "first_time": results.metrics.travel_time(by_variable="mode", steps=1),
        "external": results.metrics.trip_count(by_variable="mode", reference="external"),
        "external_history": results.metrics.trip_count(by_variable="mode", reference="external", steps="all"),
        "external_first": results.metrics.trip_count(by_variable="mode", reference="external", steps=1),
        "by_demand": results.metrics.trip_count_by_demand_group(steps="all"),
        "by_demand_first": results.metrics.trip_count_by_demand_group(steps=1),
        "immobility": results.metrics.immobility(steps="all"),
        "immobility_first": results.metrics.immobility(steps=1),
        "immobility_survey": results.metrics.immobility(reference="external"),
        "occupation": results.metrics.opportunity_occupation(steps="all", inner_zone_residents_only=False),
        "occupation_first": results.metrics.opportunity_occupation(steps=1, inner_zone_residents_only=False),
        "durations": results.metrics.activity_duration_distribution(steps="all"),
        "durations_first": results.metrics.activity_duration_distribution(steps=1),
        "activity_time": results.metrics.activity_time_series(steps="all", interval_minutes=60),
        "activity_time_first": results.metrics.activity_time_series(steps=1, interval_minutes=60),
        "step_diagnostics": results.tables.step_metrics(steps="all"),
        "first_diagnostics": results.tables.step_metrics(steps=1),
        "search_diagnostics": results.tables.adaptive_search_diagnostics(
            columns=["scenario", "phase", "outer_step"],
        ),
        "plan_steps": results.tables.plan_steps(
            steps="all", columns=["scenario", "step", "mode", "n_persons"]
        ),
        "cost_history": results.tables.costs(steps="all", columns=[
            "scenario", "step", "from", "to", "mode", "cost"
        ]),
        "final_costs": results.tables.costs(columns=[
            "scenario", "step", "from", "to", "mode", "cost"
        ]),
        "transitions": results.tables.transitions(columns=[
            "scenario", "step", "demand_group_id", "n_persons_moved"
        ]),
        "demand_groups": results.tables.demand_groups(columns=[
            "scenario", "step", "replication", "demand_group_id", "n_persons"
        ]),
        "mnl_flows": results.tables.mnl_od_mode_flows(),
    }
    consumed = []
    consumed_live = []
    for name, request in requests.items():
        if hasattr(request, "hash_path"):
            request.cache_path = tmp_path / f"{name}.parquet"
            request.hash_path = tmp_path / f"{name}.inputs-hash"
        method = "compute_lane" if getattr(request, "compute_lane", None) is not None else "compute_iteration"
        compute = getattr(request, method)
        if compute is None:
            continue
        def check_live(iteration, name=name, compute=compute, **kwargs):
            if current_pooled_run_result(run.pooled_run) is not None:
                consumed_live.append((name, iteration))
            consumed.append((name, iteration))
            return compute(iteration, **kwargs)
        setattr(request, method, check_live)

    with asset_resolution_context() as resolver:
        values = results.get_all(**requests)
        assert asset_graph_key(run.pooled_run) not in resolver.in_memory_values
    assert expanded_evaluations and checked_compactions and any(compacted_candidates)
    assert consumed_live
    assert not hasattr(run.pooled_run, "_cached_result")
    assert sorted(consumed) == sorted([
        (name, iteration) for iteration in (1, 2) for name, request in requests.items()
        if iteration in request.selected_iterations and (
            request.compute_iteration is not None or getattr(request, "compute_lane", None) is not None
        )
    ])
    for member in run.pooled_run.runs.values():
        for asset in member.iteration_state_assets:
            assert asset.coordinated_candidate_plan_steps is None
            assert asset.coordinated_current_plans is None

    # Compare both supported candidate-history representations in the same
    # model: lossless compaction and the full-table fallback.
    monkeypatch.setattr(CompactCandidateSteps, "from_frame", classmethod(lambda cls, frame, **kwargs: frame))
    other = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    reference = _test_results(other)
    comparisons = {
        "trips": reference.metrics.trip_count(by_variable="mode"),
        "filtered": reference.metrics.trip_count(by_variable="mode", modes=["car"]),
        "per_person": reference.metrics.trip_count(
            by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
        ),
        "gap": reference.metrics.trip_count(by_variable="mode", reference=("scenario", "default")),
        "project_only": reference.metrics.trip_count(by_variable="mode", scenarios=["project"]),
        "distance": reference.metrics.travel_distance(by_variable="mode"),
        "time": reference.metrics.travel_time(by_variable="mode", reference=("scenario", "default")),
        "cost": reference.metrics.cost(by_variable="mode", modes=["car"]),
        "emissions": reference.metrics.ghg_emissions(by_variable="mode"),
        "external": reference.metrics.trip_count(by_variable="mode", reference="external"),
        "immobility_survey": reference.metrics.immobility(reference="external"),
    }
    reference_steps = reference.tables.plan_steps(
        steps="all", columns=["scenario", "step", "mode", "n_persons"]
    )
    cost_history = reference.tables.costs(steps="all", columns=[
        "scenario", "step", "from", "to", "mode", "cost"
    ])
    expected_step_parts = []
    expected_cost_parts = []
    expected_tables = {}
    expected_metrics = {}

    def consume_reference(iteration):
        expected_step_parts.append(reference_steps.compute_iteration(iteration).collect())
        expected_cost_parts.append(cost_history.compute_iteration(iteration).collect())
        if iteration != 2:
            return
        for name, request in comparisons.items():
            if request.compute_iteration is not None:
                expected_metrics[name] = request.compute_iteration(iteration)
        reference_tables = {
            "demand_groups": reference.tables.demand_groups(columns=[
                "scenario", "step", "replication", "demand_group_id", "n_persons"
            ]),
            "mnl_flows": reference.tables.mnl_od_mode_flows(),
            "final_costs": reference.tables.costs(columns=[
                "scenario", "step", "from", "to", "mode", "cost"
            ]),
            "transitions": reference.tables.transitions(columns=[
                "scenario", "step", "demand_group_id", "n_persons_moved"
            ]),
        }
        expected_tables.update({
            name: request.compute_iteration(iteration).collect()
            for name, request in reference_tables.items()
        })

    with asset_resolution_context():
        _test_run(other, "weekday").pooled_run._get(step_consumer=consume_reference)
        assert len(steps) == 4
        for (ids, states), (other_ids, other_states) in zip(steps[:2], steps[2:]):
            assert ids == other_ids
            for key, (rng, plans, _) in states.items():
                other_rng, other_plans, _ = other_states[key]
                assert rng == other_rng
                assert_frame_equal(plans.sort(plans.columns), other_plans.sort(other_plans.columns),
                                   check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    expected_metrics.update(reference.get_all(**{
        name: request for name, request in comparisons.items() if request.compute_iteration is None
    }))
    for name in comparisons:
        assert_frame_equal(values[name], expected_metrics[name],
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    expected_steps = pl.concat(expected_step_parts)
    expected_tables["cost_history"] = pl.concat(expected_cost_parts)
    actual_steps = values["plan_steps"].collect()
    assert_frame_equal(actual_steps.sort(actual_steps.columns),
                       expected_steps.sort(expected_steps.columns),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    grouped = (
        values["plan_steps"].filter(pl.col("step") == 1)
        .group_by("scenario", "mode")
        .agg(people=pl.col("n_persons").sum())
        .sort("scenario", "mode")
        .collect()
    )
    expected_grouped = (
        expected_steps.filter(pl.col("step") == 1)
        .group_by("scenario", "mode")
        .agg(people=pl.col("n_persons").sum())
        .sort("scenario", "mode")
    )
    assert_frame_equal(grouped, expected_grouped, check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    values["plan_steps"].close()
    for name, expected in expected_tables.items():
        actual = values[name].collect()
        assert_frame_equal(actual.sort(actual.columns), expected.sort(expected.columns),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
        values[name].close()
    assert_frame_equal(values["history_time"].filter(pl.col("step") == 1), values["first_time"],
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    first_external = values["external_history"].filter(pl.col("step") == 1)
    assert_frame_equal(first_external.sort(first_external.columns),
                       values["external_first"].sort(first_external.columns),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert first_external["trip_count_reference"].null_count() == 0
    for history, selected in (
        ("by_demand", "by_demand_first"), ("immobility", "immobility_first"),
        ("occupation", "occupation_first"), ("durations", "durations_first"),
        ("activity_time", "activity_time_first"),
    ):
        left = values[history].filter(pl.col("step") == 1)
        right = values[selected]
        assert_frame_equal(left.sort(left.columns), right.sort(right.columns),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    diagnostics = values["step_diagnostics"].collect()
    first_diagnostics = values["first_diagnostics"].collect()
    first_rows = diagnostics.filter(pl.col("step") == 1)
    assert_frame_equal(first_rows.sort(first_rows.columns), first_diagnostics.sort(first_diagnostics.columns),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    search_diagnostics = values["search_diagnostics"].collect()
    assert set(search_diagnostics["scenario"].unique()) == {"default", "project"}
    assert set(search_diagnostics["outer_step"].unique()) == {1, 2}
    for iteration, (_, states) in enumerate(steps[:2], start=1):
        for key, (_, _, frame) in states.items():
            scenario = run.pooled_run.runs[key].scenario
            expected = frame.filter(pl.col("activity_seq_id") != 0)["n_persons"].sum()
            actual = values["history"].filter(
                (pl.col("step") == iteration) & (pl.col("scenario") == scenario)
            )["trip_count"].sum()
            assert actual == pytest.approx(expected, rel=1e-12, abs=1e-9)

    # Event capture keeps the complete run, but does not build unrequested
    # post-update costs or diagnostics.
    first_only = _test_results(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0),)
    first_metric = first_only.metrics.travel_time(by_variable="mode", steps=1)
    first_metric.cache_path = tmp_path / "first-only.parquet"
    first_metric.hash_path = tmp_path / "first-only.inputs-hash"
    final_count = len(final_states)
    observed_count = len(steps)
    first_value = first_only.get_all(time=first_metric)["time"]
    assert_frame_equal(first_value, values["first_time"], check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert len(final_states) == final_count
    assert len(steps) == observed_count + 2
    for (expected_ids, expected_states), (actual_ids, actual_states) in zip(steps[:2], steps[observed_count:]):
        assert actual_ids == expected_ids
        assert {key: state[0] for key, state in actual_states.items()} == {
            key: state[0] for key, state in expected_states.items()
        }

    def unexpected_simulation(*args, **kwargs):
        raise AssertionError("Demand groups do not need a behavior simulation.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", unexpected_simulation)
    demand_request = reference.tables.demand_groups(columns=[
        "scenario", "step", "replication", "demand_group_id", "n_persons"
    ])
    assert "No simulation" in reference.explain(groups=demand_request)["simulation"]
    demand_table = reference.get_all(groups=demand_request)["groups"]
    demand_groups = demand_table.collect()
    demand_table.close()
    expected_demand = expected_tables["demand_groups"]
    assert_frame_equal(demand_groups.sort(demand_groups.columns), expected_demand.sort(expected_demand.columns))


@pytest.mark.usefixtures("internal_asset_execution")
def test_raw_tables_stream_independent_replication_lanes(test_data, monkeypatch, tmp_path):
    """Both seeds keep the full cohort and match separate full executions."""
    setup = make_setup(test_data, n_steps=1, n_replications=2, record_events=True)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    lanes = results.explain(steps=results.tables.plan_steps())["lanes"]
    assert [(lane["replication"], lane["seed"]) for lane in lanes] == [(0, 108), (1, 109)]
    observed = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, current_states, **kwargs):
        assets, states, search = advance(coordinator, iteration, current_states, **kwargs)
        observed.append((
            tuple(search["pool"].candidate_ids.iter_rows()),
            {key: state.rng_state for key, state in states.items()},
        ))
        return assets, states, search

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    requests = {
        "steps": results.tables.plan_steps(columns=[
            "scenario", "replication", "step", "mode", "n_persons"
        ]),
        "diagnostics": results.tables.step_metrics(columns=[
            "scenario", "replication", "step", "total_loss"
        ]),
        "transitions": results.tables.transitions(columns=[
            "scenario", "replication", "step", "demand_group_id", "n_persons_moved"
        ]),
        "trips": results.metrics.trip_count(by_variable="mode"),
        "gap": results.metrics.trip_count(by_variable="mode", reference=("scenario", "default")),
        "distance": results.metrics.travel_distance(by_variable="mode"),
        "share_gap": results.metrics.travel_distance(
            by_variable="mode", normalize_by="metric_total", normalize_scope="study_area",
            reference=("scenario", "default")
        ),
        "person_gap": results.metrics.trip_count(
            by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
            reference=("scenario", "default")
        ),
        "filtered_gap": results.metrics.trip_count(
            by_variable="mode", modes=["car"], normalize_by="person_count",
            normalize_scope="study_area", reference=("scenario", "default")
        ),
        "external": results.metrics.trip_count(by_variable="mode", reference="external"),
        "external_step1": results.metrics.trip_count(by_variable="mode", reference="external", steps=1),
        "external_person": results.metrics.trip_count(
            by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
            reference="external", reference_view="values",
        ),
        "by_demand": results.metrics.trip_count_by_demand_group(),
        "immobility": results.metrics.immobility(),
        "survey_immobility": results.metrics.immobility(reference="external"),
        "durations": results.metrics.activity_duration_distribution(),
        "survey_durations": results.metrics.activity_duration_distribution(reference="external"),
        "activity_time": results.metrics.activity_time_series(interval_minutes=60),
        "survey_activity_time": results.metrics.activity_time_series(reference="external", interval_minutes=60),
        "occupation": results.metrics.opportunity_occupation(inner_zone_residents_only=False),
    }
    for name, request in requests.items():
        if hasattr(request, "hash_path"):
            request.cache_path = tmp_path / f"{name}.parquet"
            request.hash_path = tmp_path / f"{name}.inputs-hash"
    description = results.explain(**requests)
    assert observed == []
    assert [lane["seed"] for lane in description["lanes"]] == [108, 109]
    assert all({member["scenario"] for member in lane["cohort"]} == {"default", "project"}
               for lane in description["lanes"])
    tables = results.get_all(**requests)
    assert len(observed) == 2
    for context in results.run_contexts:
        assert not hasattr(context.run.pooled_run, "_cached_result")

    reference = _test_results(setup, "weekday", scenarios=["default", "project"])
    reference_requests = {
            "steps": reference.tables.plan_steps(columns=[
                "scenario", "replication", "step", "mode", "n_persons"
            ]),
            "diagnostics": reference.tables.step_metrics(columns=[
                "scenario", "replication", "step", "total_loss"
            ]),
            "transitions": reference.tables.transitions(columns=[
                "scenario", "replication", "step", "demand_group_id", "n_persons_moved"
            ]),
            "trips": reference.metrics.trip_count(by_variable="mode"),
            "gap": reference.metrics.trip_count(
                by_variable="mode", reference=("scenario", "default")
            ),
            "distance": reference.metrics.travel_distance(by_variable="mode"),
            "share_gap": reference.metrics.travel_distance(
                by_variable="mode", normalize_by="metric_total", normalize_scope="study_area",
                reference=("scenario", "default")
            ),
            "person_gap": reference.metrics.trip_count(
                by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
                reference=("scenario", "default")
            ),
            "filtered_gap": reference.metrics.trip_count(
                by_variable="mode", modes=["car"], normalize_by="person_count",
                normalize_scope="study_area", reference=("scenario", "default")
            ),
            "external": reference.metrics.trip_count(by_variable="mode", reference="external"),
            "external_step1": reference.metrics.trip_count(
                by_variable="mode", reference="external", steps=1
            ),
            "external_person": reference.metrics.trip_count(
                by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
                reference="external", reference_view="values",
            ),
            "by_demand": reference.metrics.trip_count_by_demand_group(),
            "immobility": reference.metrics.immobility(),
            "survey_immobility": reference.metrics.immobility(reference="external"),
            "durations": reference.metrics.activity_duration_distribution(),
            "survey_durations": reference.metrics.activity_duration_distribution(reference="external"),
            "activity_time": reference.metrics.activity_time_series(interval_minutes=60),
            "survey_activity_time": reference.metrics.activity_time_series(reference="external", interval_minutes=60),
            "occupation": reference.metrics.opportunity_occupation(inner_zone_residents_only=False),
    }
    for name, request in reference_requests.items():
        if hasattr(request, "hash_path"):
            request.cache_path = tmp_path / f"reference-{name}.parquet"
            request.hash_path = tmp_path / f"reference-{name}.inputs-hash"
    expected = reference.get_all(**reference_requests)
    assert len(observed) == 4
    assert observed[:2] == observed[2:]
    for name, table in tables.items():
        actual = table.collect() if name in {"steps", "diagnostics", "transitions"} else table
        if name in {"steps", "diagnostics"}:
            assert set(actual["replication"].unique()) == {0, 1}
            assert set(actual["scenario"].unique()) == {"default", "project"}
        expected_table = expected[name]
        expected_value = expected_table.collect() if name in {"steps", "diagnostics", "transitions"} else expected_table
        assert_frame_equal(actual.sort(actual.columns), expected_value.sort(expected_value.columns),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
        if name in {"steps", "diagnostics", "transitions"}:
            table.close()
            expected_table.close()


@pytest.mark.parametrize("table_name", ["plans", "plan_steps"])
@pytest.mark.usefixtures("internal_asset_execution")
def test_direct_diagnostics_read_step_from_full_cohort(test_data, monkeypatch, table_name):
    setup = make_setup(test_data)
    run = _test_run(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0), "weekday")
    advance = PooledRunAsset._advance_pooled_run_step
    observed = []

    def record_step(coordinator, iteration, states, **kwargs):
        assets, next_states, search = advance(coordinator, iteration, states, **kwargs)
        if iteration == 1:
            state = next_states[run.pooled_run_key]
            table = state.current_plans if table_name == "plans" else state.current_plan_steps
            observed.append((len(coordinator.runs), table.clone()))
        return assets, next_states, search

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    actual = run.table(table_name, iteration=1)
    assert len(observed) == 1 and observed[0][0] == 2
    expected = observed[0][1]
    sort_columns = [column for column, dtype in actual.schema.items() if dtype not in (pl.Float32, pl.Float64)]
    assert_frame_equal(actual.sort(sort_columns), expected.sort(sort_columns))


@pytest.mark.usefixtures("internal_asset_execution")
def test_direct_final_state_matches_full_cohort(test_data, monkeypatch):
    """A direct final-state request keeps the cohort's random path and result."""
    setup = make_setup(test_data)
    records = []
    first_steps = []
    advance = PooledRunAsset._advance_pooled_run_step
    finalize = PooledRunAsset._finalize_pooled_run

    def record_step(coordinator, iteration, states, **kwargs):
        assets, next_states, search = advance(coordinator, iteration, states, **kwargs)
        if len(records) < 2:
            first_steps.append({key: state.current_plan_steps.clone() for key, state in next_states.items()})
        records.append((tuple(search["pool"].candidate_ids.iter_rows()), {
            key: state.rng_state for key, state in next_states.items()
        }))
        return assets, next_states, search

    def check_release(coordinator, *args):
        if not records or len(records) > 2:
            return finalize(coordinator, *args)
        resolver = get_current_asset_resolver()
        for member in coordinator.runs.values():
            previous = member.iteration_state_assets[0]
            assert asset_graph_key(previous) not in resolver.in_memory_values
            assert previous.coordinated_candidate_plan_steps is None
        return finalize(coordinator, *args)

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", check_release)
    cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    run = _test_run(cohort, "weekday")
    with asset_resolution_context() as resolver:
        marker = InMemoryAsset({"name": "unrelated-caller-value"})
        marker_value = resolver.get_in_memory_asset(marker, object)
        actual = run._execute()
        assert not hasattr(run.pooled_run, "_cached_result")
        historical = run.iteration_table("plan_steps", 1).collect()
        assert resolver.in_memory_values[asset_graph_key(marker)] is marker_value
    expected_history = first_steps[0][run.pooled_run_key]
    assert_frame_equal(historical.sort(historical.columns), expected_history.sort(expected_history.columns),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert len(records) == 3
    assert records[0] == records[2]

    diagnostics = run.table("adaptive_search_diagnostics")
    expected_diagnostics = actual.adaptive_search_diagnostics
    outer = expected_diagnostics.filter(pl.col("phase") == "outer").sort("outer_step")
    assert outer["flow_change_index"][0] is None
    assert 0.0 <= outer["flow_change_index"][1] <= 1.0
    later_batches = expected_diagnostics.filter((pl.col("phase") == "inner") & (pl.col("search_batch") > 1))
    assert later_batches.height > 0
    assert later_batches["flow_change_index"].null_count() == 0
    assert_frame_equal(diagnostics.sort(diagnostics.columns),
                       expected_diagnostics.sort(expected_diagnostics.columns),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert len(records) == 5
    assert records[:2] == records[3:]

    # Explicitly requested run tables share one new execution and retain the
    # original, unscoped table shape.
    names = ["iteration_metrics", "plan_steps", "opportunities", "costs", "transitions", "demand_groups"]
    tables = run._resolve_run_tables({name: None for name in names})
    assert len(records) == 7
    assert records[:2] == records[5:]
    assert set(tables) == {
        "iteration_metrics", "plan_steps", "opportunities", "costs", "transitions", "demand_groups"
    }
    plan_steps = tables["plan_steps"]
    assert "scenario" not in plan_steps.columns
    assert "replication" not in plan_steps.columns
    assert plan_steps["n_persons"].sum() == pytest.approx(actual.current_plan_steps["n_persons"].sum())
    assert tables["iteration_metrics"]["step"].unique().sort().to_list() == [1, 2]
    assert tables["iteration_metrics"].schema == pl.Schema(IterationMetricsHistory.schema())
    assert tables["transitions"].schema == pl.Schema(TRANSITION_EVENT_SCHEMA)
    assert not hasattr(run.pooled_run, "_cached_result")

    other = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    other_run = _test_run(other, "weekday")
    reference = resolve_for_test(other_run.pooled_run).final_states_by_run_key[other_run.pooled_run_key]
    assert len(records) == 9
    assert records[:2] == records[7:]
    assert_frame_equal(actual.current_plans.sort(actual.current_plans.columns),
                       reference.current_plans.sort(reference.current_plans.columns),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert_frame_equal(actual.current_plan_steps.sort(actual.current_plan_steps.columns),
                       reference.current_plan_steps.sort(reference.current_plan_steps.columns),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


@pytest.mark.usefixtures("internal_asset_execution")
def test_directly_constructed_run_uses_same_cohort_engine(test_data):
    setup = make_setup(test_data, n_steps=1)
    reference = _test_run(_test_model(setup, "weekday", scenarios=["default"], replication=0), "weekday")
    expected = reference._execute()
    standalone = Run(
        population=reference.population, transport_costs=reference.transport_costs,
        activities=reference.activities, modes=reference.modes, surveys=reference.surveys,
        survey_plan_assets=reference.survey_plan_assets, parameters=reference.parameters,
        is_weekday=True, scenario="default", replication=0,
        expanded_scenarios_identity=(("default", None),),
    )
    assert standalone.pooled_run is None
    assert standalone.table("plan_steps", iteration=1).height > 0
    assert isinstance(standalone.pooled_run, PooledRunAsset)
    actual = standalone._execute()
    assert actual.rng_state == expected.rng_state
    assert_frame_equal(
        actual.current_plans.sort(actual.current_plans.columns),
        expected.current_plans.sort(expected.current_plans.columns),
        check_exact=False, rel_tol=1e-12, abs_tol=1e-9,
    )
