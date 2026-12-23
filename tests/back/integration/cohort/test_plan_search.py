import logging

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import mobility.trips.group_day_trips.plans.plan_updater as plan_updater_module
import mobility.trips.group_day_trips.plans.shared_candidate_pool as shared_pool_module
from cohort_support import make_setup, _test_model, _test_run, _test_results
from mobility.runtime.assets.resolver import asset_resolution_context
from mobility.trips.group_day_trips import BehaviorChangePhase, BehaviorChangeScope
from mobility.trips.group_day_trips.core.multi_scenario import allocation_od_mode_flows
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.plans.compact_candidate_steps import PLAN_COLUMNS
from mobility.trips.group_day_trips.plans.plan_catalogue import PlanCatalogue
from mobility.trips.group_day_trips.plans.plan_ids import PLAN_KEY_COLS
from mobility.trips.group_day_trips.plans.plan_updater import PlanUpdater


@pytest.mark.usefixtures("internal_asset_execution")
def test_restricted_choices_keep_the_same_transition_probabilities(test_data, monkeypatch):
    """Check actual scored choices before and after restricting the outer update."""
    # The unit tests cover the individual restrictions for all behavior scopes.
    scope = BehaviorChangeScope.MODE_REPLANNING
    setup = make_setup(test_data)
    setup.parameters.behavior_change.phases = [BehaviorChangePhase(start_step=2, scope=scope)]
    restrict = PlanUpdater._restrict_transition_choices
    expand = PlanUpdater.expand_context_evaluation
    checked = []

    def expand_unit_choices(updater, *args, **kwargs):
        # Exercise the unit-level path used for finite transition distances.
        return expand(updater, *args, **{**kwargs, "share_transition_probabilities": False})

    def compare(utilities, origins, evaluation, active_scope):
        narrowed = restrict(utilities, origins, evaluation, active_scope)
        time_steps = evaluation.time_sequence_steps.select("time_seq_id", "reference_time_seq_id").unique()

        def transitions(choices):
            choices = choices.join(time_steps.lazy(), on="time_seq_id", how="left").with_columns(
                reference_time_seq_id=pl.col("reference_time_seq_id").fill_null(pl.col("time_seq_id"))
            )
            return PlanUpdater().get_transition_probabilities(
                origins, choices, pl.DataFrame(), active_scope, transport_zones=None,
            ).sort(["plan_id_from", "plan_id_trans"])

        assert_frame_equal(transitions(utilities), transitions(narrowed), check_exact=True)
        checked.append(True)
        return narrowed

    monkeypatch.setattr(PlanUpdater, "_restrict_transition_choices", staticmethod(compare))
    monkeypatch.setattr(PlanUpdater, "expand_context_evaluation", expand_unit_choices)
    cohort = _test_model(setup, "weekday", scenarios=["default"], replication=0)
    with asset_resolution_context():
        _test_run(cohort, "weekday").pooled_run._get(step_consumer=lambda step: None)
    assert checked, "The test must compare at least one restricted choice set."


@pytest.mark.usefixtures("internal_asset_execution")
def test_context_transition_distances_match_unit_calculation(test_data, monkeypatch):
    """Share distance calculations without changing eligible transitions."""
    setup = make_setup(test_data)
    setup.parameters.plan_update.enable_transition_distance_model = True
    setup.parameters.plan_update.transition_distance_threshold = 100.0
    setup.parameters.plan_update.transition_distance_friction = 0.5
    setup.parameters.behavior_change.phases = [
        BehaviorChangePhase(start_step=2, scope=BehaviorChangeScope.MODE_REPLANNING)
    ]
    expand = PlanUpdater.expand_context_evaluation
    checked = []

    def compare(updater, *args, **kwargs):
        reference = expand(updater, *args, **{**kwargs, "share_transition_probabilities": False})
        result = expand(updater, *args, **kwargs)
        scope = args[3]
        settings = kwargs["transition_parameters"]
        choices = reference.possible_plan_utility.join(
            reference.time_sequence_steps.select("time_seq_id", "reference_time_seq_id").unique(),
            on="time_seq_id", how="left",
        ).with_columns(reference_time_seq_id=pl.col("reference_time_seq_id").fill_null(pl.col("time_seq_id")))
        expected = updater.get_transition_probabilities(
            reference.current_plans, choices.lazy(), reference.possible_plan_steps.collect(), scope, **settings,
        )
        actual = updater.get_context_transition_probabilities(result, scope, **settings)
        columns = [column for column in expected.columns if column not in ("plan_id_from", "plan_id_trans")]
        keys = PLAN_KEY_COLS + [column + "_trans" for column in PLAN_COLUMNS]
        assert_frame_equal(actual.select(columns).sort(keys), expected.select(columns).sort(keys),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
        checked.append(scope)
        return result

    monkeypatch.setattr(PlanUpdater, "expand_context_evaluation", compare)
    cohort = _test_model(setup, "weekday", scenarios=["default"], replication=0)
    _test_run(cohort, "weekday").pooled_run._get(step_consumer=lambda step: None)
    assert BehaviorChangeScope.MODE_REPLANNING in checked


@pytest.mark.usefixtures("internal_asset_execution")
def test_intermediate_restricted_scoring_preserves_reachable_flows(test_data, monkeypatch):
    # The unit tests exercise reachable choices under each behavior scope.
    scope = BehaviorChangeScope.MODE_REPLANNING
    setup = make_setup(test_data)
    setup.parameters.adaptive_search.max_search_batches = 3
    setup.parameters.adaptive_search.inner_consecutive_passes = 2
    setup.parameters.behavior_change.phases = [
        BehaviorChangePhase(start_step=2, scope=scope)
    ]
    evaluate = PlanUpdater.evaluate_candidate_pool
    advance = PooledRunAsset._advance_pooled_run_step
    checked = []
    scored_scopes = []

    def compare(updater, **kwargs):
        result = evaluate(updater, **kwargs)
        scope = kwargs.get("reachable_scoring_scope")
        if scope is not None:
            reference = evaluate(updater, **{
                **kwargs, "reachable_scoring_scope": None, "forced_scoring_contexts": None,
                "scoring_lookup": None, "time_index_cache": None,
            })
            update = kwargs["parameters"].plan_update
            settings = dict(
                transport_zones=kwargs["transport_zones"],
                transition_revision_probability=update.transition_revision_probability,
                transition_logit_scale=update.transition_logit_scale,
                transition_utility_pruning_delta=update.transition_utility_pruning_delta,
                min_transition_utility_gain=update.min_transition_utility_gain,
                min_plan_persons=update.min_plan_persons,
                plan_pruning_start_step=update.plan_pruning_start_step,
            )
            actual = updater.estimate_reachable_allocation(
                result, kwargs["current_plans"], kwargs["iteration"], scope, **settings,
            )
            expected = updater.estimate_reachable_allocation(
                reference, kwargs["current_plans"], kwargs["iteration"], scope, **settings,
            )
            actual_flows = allocation_od_mode_flows(actual, result.possible_plan_steps)
            expected_flows = allocation_od_mode_flows(expected, reference.possible_plan_steps)
            assert_frame_equal(actual_flows, expected_flows, check_exact=False, rel_tol=1e-10, abs_tol=1e-8)
            checked.append((result.possible_plan_utility.height, reference.possible_plan_utility.height))
        return result

    def record_step(coordinator, iteration, *args, **kwargs):
        result = advance(coordinator, iteration, *args, **kwargs)
        scored_scopes.extend(row["scored_candidate_scope"] for row in result[2]["diagnostics"])
        return result

    monkeypatch.setattr(PlanUpdater, "evaluate_candidate_pool", compare)
    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    cohort = _test_model(setup, "weekday", scenarios=["default"], replication=0)
    _test_run(cohort, "weekday").pooled_run._get(step_consumer=lambda step: None)
    assert checked, "The test must compare at least one restricted scoring batch."
    assert all(actual <= full for actual, full in checked)
    assert any(actual < full for actual, full in checked)
    assert {"all", "reachable"}.issubset(scored_scopes)


@pytest.mark.usefixtures("internal_asset_execution")
def test_single_scenario_and_batch_do_not_build_a_reusable_plan_catalogue(test_data, monkeypatch):
    setup = make_setup(test_data, n_steps=1)
    setup.parameters.adaptive_search.max_search_batches = 1

    def unexpected_cache(*args, **kwargs):
        raise AssertionError("A single batch has no later batch to reuse a plan catalogue.")

    # Section scoring still needs a compact score lookup during this batch.
    monkeypatch.setattr(PlanCatalogue, "from_candidates", classmethod(unexpected_cache))
    cohort = _test_model(setup, "weekday", scenarios=["default"], replication=0)
    with asset_resolution_context():
        _test_run(cohort, "weekday").pooled_run._get(step_consumer=lambda step: None)


@pytest.mark.usefixtures("internal_asset_execution")
def test_single_batch_only_estimates_allocation_when_flows_are_requested(test_data, monkeypatch, tmp_path, caplog):
    setup = make_setup(test_data, n_steps=2)
    setup.parameters.adaptive_search.max_search_batches = 1
    caplog.set_level(logging.INFO)
    estimate = PlanUpdater.estimate_mnl_allocation
    calls = []

    def record_estimate(updater, *args, **kwargs):
        calls.append(True)
        return estimate(updater, *args, **kwargs)

    monkeypatch.setattr(PlanUpdater, "estimate_mnl_allocation", record_estimate)
    cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    results = _test_results(cohort)
    trips = results.metrics.trip_count(by_variable="mode")
    trips.cache_path = tmp_path / "without-flows.parquet"
    trips.hash_path = tmp_path / "without-flows.hash"
    first = results.get_all(trips=trips, diagnostics=results.tables.adaptive_search_diagnostics())
    without_flows = first["trips"]
    first_diagnostics = first["diagnostics"].collect().sort(["scenario", "outer_step", "search_batch"])
    first["diagnostics"].close()
    assert not calls

    results = _test_results(cohort)
    trips = results.metrics.trip_count(by_variable="mode")
    trips.cache_path = tmp_path / "with-flows.parquet"
    trips.hash_path = tmp_path / "with-flows.hash"
    flows = results.tables.mnl_od_mode_flows()
    values = results.get_all(trips=trips, flows=flows, diagnostics=results.tables.adaptive_search_diagnostics())
    assert len(calls) == 2  # One final-step estimate for each scenario.
    assert not values["flows"].collect().is_empty()
    values["flows"].close()
    assert_frame_equal(without_flows, values["trips"], check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert_frame_equal(
        first_diagnostics,
        values["diagnostics"].collect().sort(["scenario", "outer_step", "search_batch"]),
    )
    values["diagnostics"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_time_index_reuse_preserves_cohort_results_and_random_state(test_data, monkeypatch):
    setup = make_setup(test_data, n_steps=2)
    setup.parameters.adaptive_search.max_search_batches = 2
    assign = plan_updater_module.assign_time_sequence_ids
    advance = PooledRunAsset._advance_pooled_run_step
    use_cache = [True]
    hits = []
    states = []

    def assign_with_optional_cache(steps, schedule_steps, *, index_cache=None):
        if use_cache[0] and index_cache is not None and index_cache.schedules is schedule_steps:
            hits.append(True)
        return assign(steps, schedule_steps, index_cache=index_cache if use_cache[0] else None)

    def record_state(coordinator, iteration, current_states, **kwargs):
        assets, next_states, search = advance(coordinator, iteration, current_states, **kwargs)
        states.append((tuple(search["pool"].candidate_ids.iter_rows()), {
            key: (state.rng_state, state.current_plans.clone()) for key, state in next_states.items()
        }))
        return assets, next_states, search

    monkeypatch.setattr(plan_updater_module, "assign_time_sequence_ids", assign_with_optional_cache)
    monkeypatch.setattr(shared_pool_module, "assign_time_sequence_ids", assign_with_optional_cache)
    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_state)
    for enabled in (True, False):
        use_cache[0] = enabled
        cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
        with asset_resolution_context():
            _test_run(cohort, "weekday").pooled_run._get(step_consumer=lambda step: None)
    assert hits
    assert len(states) == 4
    for (actual_ids, actual_states), (expected_ids, expected_states) in zip(states[:2], states[2:]):
        assert actual_ids == expected_ids
        for key, (rng, plans) in actual_states.items():
            expected_rng, expected_plans = expected_states[key]
            assert rng == expected_rng
            assert_frame_equal(plans.sort(plans.columns), expected_plans.sort(expected_plans.columns),
                               check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


@pytest.mark.usefixtures("internal_asset_execution")
def test_whole_plan_reuse_is_reproducible_after_behavior_change(test_data, monkeypatch):
    """Reuse remains scenario-local and reproducible when destination replanning starts."""
    import mobility.trips.group_day_trips.core.pooled_run as coordinator_module
    from mobility.trips.group_day_trips.plans.whole_plan_cache import WholePlanMemoryBudget

    setup = make_setup(test_data, n_steps=2)
    setup.parameters.destination_sequences.sampling_method = "utility"
    setup.parameters.behavior_change.phases = [
        BehaviorChangePhase(start_step=2, scope=BehaviorChangeScope.DESTINATION_REPLANNING)
    ]
    setup.parameters.adaptive_search.max_search_batches = 2
    states = []
    reuse_calls = []
    current_step = [None]
    advance = PooledRunAsset._advance_pooled_run_step
    reuse = plan_updater_module.run_reuse

    def record_reuse(*args, **kwargs):
        result = reuse(*args, **kwargs)
        if result is not None:
            reuse_calls.append(current_step[0])
        return result

    def record_state(coordinator, iteration, current_states, **kwargs):
        current_step[0] = iteration
        assets, next_states, search = advance(coordinator, iteration, current_states, **kwargs)
        states.append({key: (state.rng_state, state.current_plans.clone()) for key, state in next_states.items()})
        return assets, next_states, search

    monkeypatch.setattr(plan_updater_module, "run_reuse", record_reuse)
    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_state)
    for enabled in (False, True, True):
        monkeypatch.setattr(coordinator_module, "WholePlanMemoryBudget",
                            lambda: WholePlanMemoryBudget(max_bytes=3 * 1024**3 if enabled else 0))
        model = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
        with asset_resolution_context():
            _test_run(model, "weekday").pooled_run._get(step_consumer=lambda step: None)
    assert 2 in reuse_calls, "Reuse must run after the behavior-change phase starts."
    assert len(states) == 6
    # Current ordering is stable on this small case; other datasets may draw
    # differently while remaining reproducible under the same implementation.
    for baseline, first, second in zip(states[:2], states[2:4], states[4:]):
        assert baseline.keys() == first.keys() == second.keys()
        for key in baseline:
            for left, right in ((baseline[key], first[key]), (first[key], second[key])):
                assert left[0] == right[0]
                assert_frame_equal(left[1].sort(left[1].columns), right[1].sort(right[1].columns), check_exact=True)
