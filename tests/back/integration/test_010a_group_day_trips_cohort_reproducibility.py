from batch_test_support import resolve_for_test
from batch_test_support import batch_for_model
"""Compare live results with an independent complete cohort execution."""


import weakref
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import mobility
import mobility.runtime.assets.dag_ui as dag_ui
from batch_test_support import output_templates as day_trip_outputs
import mobility.trips.group_day_trips.plans.plan_updater as plan_updater_module
import mobility.trips.group_day_trips.plans.shared_candidate_pool as shared_pool_module
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.runtime.assets.graph import asset_graph_key
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.resolver import asset_resolution_context, get_current_asset_resolver
from mobility.runtime.scenarios import Scenario
from mobility.surveys.france import EMPMobilitySurvey
from mobility.trips.group_day_trips import (
    BehaviorChangePhase,
    BehaviorChangeScope,
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.core.pooled_run_result import current_pooled_run_result
from mobility.trips.group_day_trips.core.multi_scenario import allocation_od_mode_flows, represented_od_mode_flows
from mobility.trips.group_day_trips.core.run import Run
from mobility.trips.group_day_trips.evaluation.iteration_metrics import IterationMetricsHistory
from mobility.trips.group_day_trips.iterations.iterations import Iterations
from mobility.trips.group_day_trips.plans.compact_candidate_steps import CompactCandidateSteps, PLAN_COLUMNS
from mobility.trips.group_day_trips.plans.plan_ids import PLAN_KEY_COLS
from mobility.trips.group_day_trips.plans.candidate_plan_steps import CandidatePlanStepsAsset
from mobility.trips.group_day_trips.plans.plan_updater import PlanUpdater
from mobility.trips.group_day_trips.plans.plan_catalogue import PlanCatalogue
from mobility.trips.group_day_trips.plans.scoring_contexts import ScoringContexts
from mobility.trips.group_day_trips.plans.scoring_contexts import ScoringLookup
from mobility.trips.group_day_trips.results.assets.metric import Metric
from mobility.trips.group_day_trips.results.result_table import ResultTable
from mobility.trips.group_day_trips.results.results import GroupDayTripsResultPlanner
from mobility.trips.group_day_trips.transitions.transition_schema import TRANSITION_EVENT_SCHEMA
from mobility.transport.graphs.modified.modifiers.speed_modifier import NewRoadModifier


class _TestResultScope(GroupDayTripsResultPlanner):
    """Test adapter for exercising the internal result planner directly."""

    def __init__(self, *, model, **kwargs):
        self._model = model
        self.parameters = model.parameters
        super().__init__(**kwargs)
        self.tables = self._table_builder
        self.metrics = self._metric_builder
        self.diagnostics = self.tables

    def get_all(self, **requests):
        return self._execute_requests(requests)

    def _validate_model_scope(self):
        self._model._validate_model_scope()


def test_result_scope_exposes_model_replication_seeds():
    parameters = GroupDayTripsParameters(run=GroupDayTripsRunParameters(seeds=[108, 109]))
    model = SimpleNamespace(parameters=parameters)
    scope = _TestResultScope(
        model=model, run=lambda *args, **kwargs: None, day_type="weekday",
        expanded_scenarios=[Scenario(name="default")], n_replications=2,
    )
    assert scope.parameters is parameters
    assert [scope.parameters.run.seed_for_replication(replication) for replication in scope.replications] == [108, 109]


def make_setup(test_data, *, n_steps=2, n_replications=1, record_events=False, sensitivity=False, congestion=False):
    zones = mobility.TransportZones(
        local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
        radius=test_data["transport_zones_radius"],
    )
    population = mobility.Population(zones, sample_size=test_data["population_sample_size"])
    return PopulationGroupDayTrips(

        population=population,
        modes=[mobility.CarMode(
            zones, congestion=congestion, generalized_cost_parameters=mobility.GeneralizedCostParameters(
                cost_of_distance=mobility.ParameterValue.by_scenario(
                    default=(mobility.SensitivityValue.relative(0.1, [0.5], name="car_cost")
                             if sensitivity else 0.1),
                    project=(mobility.SensitivityValue.relative(0.2, [0.5], name="car_cost")
                             if sensitivity else 0.2),
                ),
            ),
        )],
        activities=[HomeActivity(), WorkActivity(), OtherActivity(population=population)],
        surveys=[EMPMobilitySurvey()],
        scenarios=[Scenario(name="default"), Scenario(name="project")],
        parameters=GroupDayTripsParameters(
            outputs={"cache_step_events": record_events},
            run=GroupDayTripsRunParameters(
                n_steps=n_steps, n_replications=n_replications,
                n_steps_per_cost_update=0,
                seed=108 if n_replications == 1 else 0,
                seeds=None if n_replications == 1 else [108, 109],
            ),
            destination_sequences=GroupDayTripsDestinationSequenceParameters(
                dest_prob_cutoff=0.9, cost_uncertainty_sd=1.0,
            ),
            mode_sequences=GroupDayTripsModeSequenceParameters(
                k_mode_sequences=3, mode_sequence_search_parallel=False,
            ),
        ),
    )


def _test_model(setup, day_type="weekday", *, scenarios=None, replication=None,
                replications=None, sensitivity_cases=None):
    """Build a fresh fixed cohort for engine and checkpoint tests."""
    selected = list(setup.scenarios if scenarios is None else scenarios)
    declarations = [
        scenario.model_copy(update={"enabled": scenario.name in selected})
        for scenario in setup.scenario_definitions.values()
    ]
    model = PopulationGroupDayTrips(
        population=setup.population, modes=setup.modes, activities=setup.activities,
        surveys=setup.surveys, parameters=setup.parameters, day_type=day_type,
        scenarios=declarations,
    )
    if sensitivity_cases is not None:
        assert list(model.sensitivity_cases) == list(sensitivity_cases)
    model._test_replication = replication
    model._test_replications = replications
    return model


def _test_run(model, day_type="weekday", *, scenario=None, sensitivity_case=None, replication=None):
    """Access one internal run while preserving its full coordinated cohort."""
    if replication is None:
        replication = getattr(model, "_test_replication", None)
    if sensitivity_case is not None:
        scenario = next(item for item in model.expanded_scenarios
                        if item.name == (scenario or "default") and item.sensitivity_case_id == sensitivity_case.case_id)
    return model._run_for_scenario(
        day_type, scenario=scenario, replication=0 if replication is None else replication,
    )


def _test_results(model, day_type="weekday", *, scenarios=None, sensitivity_cases=None,
                  replication=None, replications=None):
    """Build an internal result scope over the model's existing cohort."""
    if replication is None and replications is None:
        replication = getattr(model, "_test_replication", None)
        replications = getattr(model, "_test_replications", None)
    return _TestResultScope(
        model=model,
        run=model._run_for_scenario, day_type=day_type,
        expanded_scenarios=[item for item in model.expanded_scenarios
                            if item.name in (model.scenarios if scenarios is None else scenarios)
                            and item.sensitivity_case_id in {"base" if case is None else case.case_id
                                for case in (model.sensitivity_cases if sensitivity_cases is None else sensitivity_cases)}],
        n_replications=model.n_replications, replication=replication, replications=replications,
    )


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
def test_result_and_cohort_identity_include_other_scenario_timetable(test_data, tmp_path):
    """A filtered result still depends on every scenario sharing its search."""
    feed = tmp_path / "project-service.zip"
    feed.write_bytes(b"first timetable")
    default_feed = tmp_path / "default-service.zip"
    default_feed.write_bytes(b"default timetable")
    setup = make_setup(test_data, congestion=True)
    setup.parameters.outputs.checkpoint_each_step = True
    setup.parameters.run.n_steps_per_cost_update = 1
    # The file is an identity input only: constructing these requests does not
    # open it as a timetable or run the simulation.
    zones = setup.population.inputs["transport_zones"]
    walk = mobility.WalkMode(zones)
    setup.modes.append(mobility.PublicTransportMode(
        zones, first_leg_mode=walk, last_leg_mode=walk,
        routing_parameters=mobility.PublicTransportRoutingParameters(
            gtfs_source="files", gtfs_files=mobility.ParameterValue.by_scenario(
                default=[str(default_feed)], project=[str(feed)]
            ),
        ),
    ))

    def identities():
        cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
        run = _test_run(cohort, "weekday", scenario="default")
        result = _test_results(cohort, scenarios=["default"])
        metric = result.metrics.trip_count(by_variable="mode")
        return (
            run.run_context.inputs_hash,
            run.iterations.run_inputs_hash,
            run.pooled_run.inputs_hash,
            run.pooled_run._checkpoint_hash(1),
            metric.inputs_hash,
            run.iteration_state_assets[0].inputs_hash,
            run.iteration_transport_cost_assets[1].congestion_flows.inputs_hash,
        )

    before = identities()
    cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    filtered = _test_results(cohort, scenarios=["default"])
    old_request = filtered.metrics.trip_count(by_variable="mode")
    feed.write_bytes(b"revised timetable")
    with pytest.raises(RuntimeError, match="changed during execution"):
        filtered.explain(trips=old_request)
    with pytest.raises(RuntimeError, match="changed during execution"):
        resolve_for_test(old_request)
    with pytest.raises(RuntimeError, match="changed during execution"):
        _test_run(cohort, "weekday", scenario="default").table("plan_steps")
    after = identities()
    assert before[0] == after[0]
    assert all(old != new for old, new in zip(before[1:], after[1:]))


@pytest.mark.usefixtures("internal_asset_execution")
def test_state_and_congestion_identity_include_search_and_cohort(test_data):
    """Different shared searches cannot reuse one another's road assignments."""
    setup = make_setup(test_data, n_steps=2, congestion=True)
    setup.parameters.run.n_steps_per_cost_update = 1

    def identities(scenarios):
        run = _test_run(_test_model(setup, "weekday", scenarios=scenarios, replication=0),
            "weekday", scenario="default"
        )
        costs = run.iteration_transport_cost_assets[1]
        road_flows = costs.transport_costs.build_road_flow_asset(costs.congestion_flows.person_od_flows_by_mode)
        graph = setup.modes[0].inputs["travel_costs"].asset_for_flow_asset(road_flows).congested_path_graph
        return (
            run.iteration_state_assets[0].inputs_hash,
            costs.congestion_flows.inputs_hash,
            graph.inputs_hash,
        )

    setup.parameters.adaptive_search.max_search_batches = 1
    single_batch = identities(["default"])
    setup.parameters.adaptive_search.max_search_batches = 2
    two_batches = identities(["default"])
    two_scenarios = identities(["default", "project"])
    assert all(first != second for first, second in zip(single_batch, two_batches))
    assert all(first != second for first, second in zip(two_batches, two_scenarios))


@pytest.mark.usefixtures("internal_asset_execution")
def test_configured_output_cohort_has_all_scenarios_and_sensitivity_cases(test_data):
    """The flat workflow fixes a full joint cohort before executing outputs."""
    setup = make_setup(test_data, n_steps=2, sensitivity=True)
    model = PopulationGroupDayTrips(
        population=setup.population, modes=setup.modes, activities=setup.activities,
        surveys=setup.surveys, parameters=setup.parameters,
        scenarios=[Scenario(name="default"), Scenario(name="project")],

    )
    model_batch = batch_for_model(model, {"trips": day_trip_outputs.trip_count(by_variable="mode", scenarios="default")})
    plan = model_batch.explain()
    assert plan["run_count"] == 4
    assert {(item["scenario"], item["sensitivity_case"]) for item in plan["lanes"][0]["cohort"]} == {
        ("default", "base"), ("project", "base"),
        ("default", "car_cost_1"), ("project", "car_cost_1"),
    }
    contexts = model.run_contexts
    assert len({id(context.run.pooled_run) for context in contexts}) == 1


@pytest.mark.usefixtures("internal_asset_execution")
def test_dag_viewer_uses_configured_scenario_and_sensitivity_contexts(test_data, monkeypatch):
    setup = make_setup(test_data, n_steps=1, n_replications=2, sensitivity=True)
    monkeypatch.setattr(dag_ui, "_raise_if_dash_is_missing", lambda: None)
    monkeypatch.setattr(
        PooledRunAsset, "_get",
        lambda *args, **kwargs: pytest.fail("The DAG viewer must not run the simulation."),
    )
    monkeypatch.setattr(dag_ui, "create_asset_dag_app_from_graph", lambda graph, **kwargs: graph)
    graph = dag_ui.create_group_day_trips_dag_app(setup, scenarios=["project"])
    contexts = {context for _, data in graph.nodes(data=True) for context in data["run_contexts"]}
    assert contexts == {
        "project|weekday|0", "project|weekday|1",
        "project [car_cost_1]|weekday|0", "project [car_cost_1]|weekday|1",
    }


@pytest.mark.usefixtures("internal_asset_execution")
def test_sensitivity_display_labels_do_not_change_cohort_identity(test_data):
    setup = make_setup(test_data, n_steps=1)

    def identities(label):
        car = mobility.CarMode(
            setup.population.transport_zones,
            generalized_cost_parameters=mobility.GeneralizedCostParameters(
                cost_constant=mobility.SensitivityValue.relative(3.0, [-0.2], label=label),
            ),
        )
        model = PopulationGroupDayTrips(
            population=setup.population, modes=[car], activities=setup.activities,
            surveys=setup.surveys, parameters=setup.parameters,

        )
        return [
            (context.run.run_context.inputs_hash, context.run.iterations.run_inputs_hash)
            for context in model.run_contexts
        ]

    assert identities("Car cost") == identities("Driving cost")


@pytest.mark.usefixtures("internal_asset_execution")
def test_configured_output_matches_joint_scenario_results(test_data, tmp_path, monkeypatch):
    """Compare public trip counts with an independently executed cohort."""
    setup = make_setup(test_data, n_steps=1)
    reference_model = _test_model(setup, scenarios=["default", "project"], replication=0)
    reference_run = _test_run(reference_model)
    reference_coordinator = reference_run.pooled_run
    reference_states = resolve_for_test(reference_coordinator).final_states_by_run_key
    reference = pl.concat([
        reference_states[key].current_plan_steps
        .filter(pl.col("activity_seq_id") != 0)
        .group_by("mode")
        .agg(pl.col("n_persons").sum().alias("trip_count"))
        .with_columns(pl.lit(run.scenario).alias("scenario"), pl.col("mode").cast(pl.String))
        for key, run in reference_coordinator.runs.items()
    ]).sort(["scenario", "mode"])

    model = PopulationGroupDayTrips(
        population=setup.population, modes=setup.modes, activities=setup.activities,
        surveys=setup.surveys, parameters=setup.parameters,
        scenarios=[Scenario(name="default"), Scenario(name="project")],

    )
    model_batch = batch_for_model(model, {"trips": day_trip_outputs.trip_count(by_variable="mode")})
    assert model._run_for_scenario("weekday") is not reference_run
    metric_init = Metric.__init__

    def isolated_metric(metric, *args, **kwargs):
        metric_init(metric, *args, **kwargs)
        metric.cache_path = tmp_path / metric.cache_path.name
        metric.hash_path = metric.cache_path.with_suffix(".inputs-hash")

    monkeypatch.setattr(Metric, "__init__", isolated_metric)
    actual = model_batch.compute()["trips"].select("scenario", "mode", "trip_count").sort(["scenario", "mode"])
    assert_frame_equal(actual, reference.select(actual.columns), check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


def test_configured_outputs_run_scenarios_and_sensitivity_together(test_data):
    """One small simulation returns every case in its tables and plot."""
    setup = make_setup(test_data, n_steps=1, n_replications=2, sensitivity=True)
    model = PopulationGroupDayTrips(
        population=setup.population, modes=setup.modes, activities=setup.activities,
        surveys=setup.surveys, parameters=setup.parameters,
        scenarios=[Scenario(name="default"), Scenario(name="project")],

    )
    model_batch = batch_for_model(model, {
            "trips": day_trip_outputs.trip_count(by_variable="mode"),
            "trips_by_seed": day_trip_outputs.trip_count(by_variable="mode", per_replication=True),
            "steps": day_trip_outputs.plan_steps(columns=["scenario", "sensitivity_case"]),
            "plot": day_trip_outputs.trip_count(
                by_variable="mode", output="plot", show_sensitivity=True,
            ),
        })
    values = model_batch.compute()
    assert values["trips"].select("scenario", "sensitivity_case").unique().height == 4
    assert values["trips_by_seed"].select("scenario", "sensitivity_case", "replication").unique().height == 8
    means = values["trips_by_seed"].group_by("scenario", "sensitivity_case", "mode").agg(
        pl.col("trip_count").mean(),
    ).sort("scenario", "sensitivity_case", "mode")
    expected = values["trips"].select("scenario", "sensitivity_case", "mode", "trip_count").sort(
        "scenario", "sensitivity_case", "mode",
    )
    # These are independently reduced floating-point sums, so allow rounding
    # at a scale far below one represented trip.
    assert_frame_equal(means, expected, check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert values["steps"].collect().unique().height == 4
    assert len(values["plot"].data) == 4
    values["steps"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_result_and_cohort_identity_include_other_scenario_road(test_data, tmp_path):
    """Editing a shared cohort member's road file invalidates filtered results."""
    road = tmp_path / "project-road.geojson"
    road.write_text("first geometry", encoding="utf-8")
    default_road = tmp_path / "default-road.geojson"
    default_road.write_text("default geometry", encoding="utf-8")
    setup = make_setup(test_data, congestion=True)
    setup.parameters.outputs.checkpoint_each_step = True
    setup.parameters.run.n_steps_per_cost_update = 1
    modifier = NewRoadModifier(mobility.ParameterValue.by_scenario(
        default=str(default_road), project=str(road),
    ))
    setup.modes[0].inputs["travel_costs"].inputs["speed_modifiers"].append(modifier)

    def identities():
        cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
        run = _test_run(cohort, "weekday", scenario="default")
        metric = _test_results(cohort, scenarios=["default"]).metrics.trip_count(by_variable="mode")
        return (
            run.run_context.inputs_hash, run.iterations.run_inputs_hash,
            run.pooled_run._checkpoint_hash(1),
            metric.inputs_hash, run.iteration_state_assets[0].inputs_hash,
            run.iteration_transport_cost_assets[1].congestion_flows.inputs_hash,
        )

    before = identities()
    cohort = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    filtered = _test_results(cohort, scenarios=["default"])
    old_request = filtered.metrics.trip_count(by_variable="mode")
    road.write_text("changed geometry", encoding="utf-8")
    with pytest.raises(RuntimeError, match="changed during execution"):
        resolve_for_test(old_request)
    after = identities()
    assert before[0] == after[0]
    assert all(old != new for old, new in zip(before[1:], after[1:]))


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
def test_custom_demand_group_metric_does_not_run_steps(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0),)
    dependency = results.tables.demand_groups(steps="all")
    metric = Metric(
        name="custom_group_count", results=results, dependencies=[dependency],
        planned_outputs=dependency.planned_outputs, query={},
        compute=lambda: resolve_for_test(dependency).group_by(["scenario", "step"]).len(),
    )
    metric.cache_path = tmp_path / "groups.parquet"
    metric.hash_path = tmp_path / "groups.inputs-hash"

    def unexpected_step(*args, **kwargs):
        raise AssertionError("The demand-group metric must not run a simulation step.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", unexpected_step)
    opportunities = results.tables._table("opportunities", iterations="last")
    assert "No simulation" in results.explain(opportunities=opportunities)["simulation"]
    values = results.get_all(custom=metric, groups=dependency, opportunities=opportunities)
    expected = values["groups"].collect().group_by(["scenario", "step"]).len()
    assert_frame_equal(values["custom"].sort(expected.columns), expected.sort(expected.columns))
    assert set(values["opportunities"].collect()["scenario"]) == {"default", "project"}
    values["groups"].close()
    values["opportunities"].close()

    derived = Metric(
        name="groups_and_population", results=results, dependencies=[metric, dependency],
        planned_outputs=dependency.planned_outputs, query={},
        compute=lambda: resolve_for_test(metric).lazy().join(
            resolve_for_test(dependency).group_by("scenario", "step").agg(pl.col("n_persons").sum().alias("people")),
            on=["scenario", "step"],
        ),
    )
    derived.cache_path = tmp_path / "derived-groups.parquet"
    derived.hash_path = tmp_path / "derived-groups.inputs-hash"
    metric.hash_path.unlink()
    assert "No simulation" in results.explain(derived=derived)["simulation"]
    combined = results.get_all(derived=derived)["derived"]
    assert_frame_equal(combined.drop("people").sort(expected.columns), expected.sort(expected.columns))
    assert (combined["people"] > 0).all()
    derived.hash_path.unlink()
    shared = results.get_all(derived=derived, groups=dependency)
    assert_frame_equal(shared["derived"].sort(combined.columns), combined.sort(combined.columns))
    assert not shared["groups"].collect().is_empty()
    shared["groups"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_custom_table_metric_shares_cohort_execution(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data, n_steps=1, n_replications=2)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    dependency = results.tables.plan_steps(steps="all")

    class Reference(FileAsset):
        def __init__(self):
            super().__init__({"version": 1}, tmp_path / "reference.parquet")

        def create_and_get_asset(self):
            pl.DataFrame({"factor": [2]}).write_parquet(self.cache_path)
            return self.get_cached_asset()

        def get_cached_asset(self):
            return pl.scan_parquet(self.cache_path)

    reference = Reference()
    custom = Metric(
        name="custom_step_rows", results=results, dependencies=[dependency, reference],
        planned_outputs=dependency.planned_outputs, query={},
        compute=lambda: resolve_for_test(dependency).group_by(["replication", "scenario", "step"]).len()
        .join(resolve_for_test(reference), how="cross"),
    )
    custom.cache_path = tmp_path / "custom.parquet"
    custom.hash_path = tmp_path / "custom.inputs-hash"
    independent = Metric(
        name="reference_only", results=results, dependencies=[reference], query={},
        compute=lambda: resolve_for_test(reference).select(value=pl.col("factor") * 2),
    )
    independent.cache_path = tmp_path / "reference-only.parquet"
    independent.hash_path = tmp_path / "reference-only.inputs-hash"
    assert "No simulation" in results.explain(reference=independent)["simulation"]
    description = results.explain(custom=custom, reference=independent,
                                  table=results.tables.plan_steps(steps="all"))
    assert all(lane["final_costs"] == "not needed" and lane["inner_flow_diagnostics"] == "not needed"
               for lane in description["lanes"])
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        assert not kwargs["keep_inner_flows"]
        steps.append((coordinator.runs[coordinator.run_keys[0]].replication, iteration))
        return advance(coordinator, iteration, *args, **kwargs)

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("Explicit step tables do not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    values = results.get_all(
        custom=custom, reference=independent, table=results.tables.plan_steps(steps="all"),
    )
    expected = (values["table"].collect().group_by(["replication", "scenario", "step"]).len()
                .with_columns(factor=pl.lit(2, dtype=pl.Int64)))
    assert_frame_equal(values["custom"].sort(expected.columns), expected.sort(expected.columns))
    assert values["reference"]["value"].to_list() == [4]
    assert steps == [(0, 1), (1, 1)]
    values["table"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_unknown_metric_dependency_does_not_split_supported_requests(test_data, monkeypatch, tmp_path):
    """Known tables and metrics still share a run alongside an unknown input."""
    setup = make_setup(test_data, n_steps=1)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])

    class CustomInput(InMemoryAsset):
        def __init__(self):
            super().__init__({"name": "independent custom input"})

        def create_and_get_asset(self):
            return pl.DataFrame({"value": [7]})

    source = CustomInput()
    custom = Metric(
        name="custom_unknown_input", results=results, dependencies=[source], query={},
        compute=lambda: resolve_for_test(source),
    )
    custom.cache_path = tmp_path / "custom.parquet"
    custom.hash_path = tmp_path / "custom.inputs-hash"
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        steps.append(iteration)
        return advance(coordinator, iteration, *args, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    values = results.get_all(
        custom=custom,
        trips=results.metrics.trip_count(by_variable="mode", steps="all"),
        table=results.tables.plan_steps(steps="all", columns=["scenario", "step", "mode"]),
    )
    assert steps == [1]
    assert values["custom"]["value"].to_list() == [7]
    assert set(values["table"].collect()["step"].to_list()) == {1}
    assert set(values["trips"]["step"].to_list()) == {1}
    values["table"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_requested_metric_and_derived_metric_share_the_cohort(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data, n_steps=1)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    trips = results.metrics.trip_count(by_variable="mode", steps="all")
    trips.cache_path = tmp_path / "trips.parquet"
    trips.hash_path = tmp_path / "trips.inputs-hash"
    derived = Metric(
        name="derived_trip_counts", results=results, dependencies=[trips],
        planned_outputs=trips.planned_outputs, query={},
        compute=lambda: resolve_for_test(trips).with_columns(doubled=pl.col("trip_count") * 2),
    )
    derived.cache_path = tmp_path / "derived.parquet"
    derived.hash_path = tmp_path / "derived.inputs-hash"
    outer = Metric(
        name="derived_again", results=results, dependencies=[derived],
        planned_outputs=trips.planned_outputs, query={},
        compute=lambda: resolve_for_test(derived).with_columns(added=pl.col("doubled") + 1),
    )
    outer.cache_path = tmp_path / "outer.parquet"
    outer.hash_path = tmp_path / "outer.inputs-hash"
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        steps.append(iteration)
        return advance(coordinator, iteration, *args, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    values = results.get_all(
        outer=outer, derived=derived, trips=trips,
        table=results.tables.plan_steps(steps="all", columns=["scenario", "step", "mode"]),
    )
    assert steps == [1]
    assert_frame_equal(values["derived"].drop("doubled"), values["trips"])
    assert values["derived"]["doubled"].to_list() == (values["trips"]["trip_count"] * 2).to_list()
    assert values["outer"]["added"].to_list() == (values["derived"]["doubled"] + 1).to_list()
    values["table"].close()
    steps.clear()
    cached = results.get_all(outer=outer)["outer"]
    assert steps == []
    assert_frame_equal(cached, values["outer"])

    # A missing upstream metric is scheduled with an unrequested chain, rather
    # than rebuilt separately by each derived metric's cache preparation.
    trips.hash_path.unlink()
    derived.hash_path.unlink()
    outer.hash_path.unlink()
    recomputed = results.get_all(outer=outer)["outer"]
    assert steps == [1]
    assert_frame_equal(recomputed, values["outer"])


@pytest.mark.usefixtures("internal_asset_execution")
def test_derived_metric_shares_metric_and_table_dependencies(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    trips = results.metrics.trip_count(by_variable="mode", steps=1)
    trips.cache_path = tmp_path / "trips.parquet"
    trips.hash_path = tmp_path / "trips.inputs-hash"
    table = results.tables.plan_steps(steps=1, columns=["scenario", "step", "mode"])
    derived = Metric(
        name="trips_and_rows", results=results, dependencies=[trips, table],
        planned_outputs=[*trips.planned_outputs, *table.planned_outputs], query={},
        compute=lambda: resolve_for_test(trips).lazy().join(
            resolve_for_test(table).group_by("scenario", "step").len(), on=["scenario", "step"],
        ),
    )
    derived.cache_path = tmp_path / "mixed.parquet"
    derived.hash_path = tmp_path / "mixed.inputs-hash"
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        steps.append(iteration)
        assert not kwargs["keep_inner_flows"]
        return advance(coordinator, iteration, *args, **kwargs)

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("Earlier-step dependencies do not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    values = results.get_all(derived=derived)["derived"]
    assert steps == [1]
    assert set(values["scenario"]) == {"default", "project"}
    assert (values["len"] > 0).all()


@pytest.mark.usefixtures("internal_asset_execution")
def test_derived_earlier_step_metric_does_not_build_final_outputs(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    trips = results.metrics.trip_count(by_variable="mode", steps=1)
    trips.cache_path = tmp_path / "first-trips.parquet"
    trips.hash_path = tmp_path / "first-trips.inputs-hash"
    derived = Metric(
        name="derived_first_step", results=results, dependencies=[trips],
        planned_outputs=trips.planned_outputs, query={},
        compute=lambda: resolve_for_test(trips).with_columns(doubled=pl.col("trip_count") * 2),
    )
    derived.cache_path = tmp_path / "derived.parquet"
    derived.hash_path = tmp_path / "derived.inputs-hash"
    assert results.explain(derived=derived)["lanes"][0]["final_costs"] == "not needed"
    retained = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        retained.append(kwargs["keep_inner_flows"])
        return advance(coordinator, iteration, *args, **kwargs)

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("An earlier-step metric does not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    result = results.get_all(derived=derived)["derived"]
    assert not result.is_empty()
    assert retained == [False]


@pytest.mark.usefixtures("internal_asset_execution")
def test_custom_inner_flow_metric_keeps_final_flows(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    setup.parameters.adaptive_search.max_search_batches = 2
    results = _test_results(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0),)
    flows = results.tables.mnl_od_mode_flows()
    metric = Metric(
        name="custom_flow_rows", results=results, dependencies=[flows],
        planned_outputs=flows.planned_outputs, query={},
        compute=lambda: resolve_for_test(flows).group_by("scenario").len(),
    )
    metric.cache_path = tmp_path / "flow-rows.parquet"
    metric.hash_path = tmp_path / "flow-rows.inputs-hash"
    derived = Metric(
        name="derived_flow_rows", results=results, dependencies=[metric],
        planned_outputs=metric.planned_outputs, query={},
        compute=lambda: resolve_for_test(metric).with_columns(doubled=pl.col("len") * 2),
    )
    derived.cache_path = tmp_path / "derived-flow-rows.parquet"
    derived.hash_path = tmp_path / "derived-flow-rows.inputs-hash"
    lane = results.explain(derived=derived)["lanes"][0]
    assert lane["final_costs"] == "not needed"
    assert lane["inner_flow_diagnostics"] == "planned"
    advance = PooledRunAsset._advance_pooled_run_step
    retained = []
    batches = []
    fresh_calls = []
    estimate = PlanUpdater.estimate_mnl_allocation

    def record_fresh(updater, *args, **kwargs):
        fresh_calls.append(True)
        return estimate(updater, *args, **kwargs)

    def record_step(coordinator, iteration, *args, **kwargs):
        retained.append(kwargs["keep_inner_flows"])
        result = advance(coordinator, iteration, *args, **kwargs)
        batches.append(result[2]["search_batches"])
        return result

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("Inner-flow diagnostics do not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PlanUpdater, "estimate_mnl_allocation", record_fresh)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    values = results.get_all(custom=metric, derived=derived)
    assert set(values["custom"]["scenario"]) == {"default", "project"}
    assert values["derived"]["doubled"].to_list() == (values["custom"]["len"] * 2).to_list()
    assert retained == [False, True]
    assert batches[-1] == 2
    assert len(fresh_calls) == 2  # One final diagnostic for each scenario.


@pytest.mark.usefixtures("internal_asset_execution")
def test_cached_metric_does_not_trigger_unneeded_final_costs(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0),)
    metric = results.metrics.trip_count(by_variable="mode")
    metric.cache_path = tmp_path / "cached.parquet"
    metric.hash_path = tmp_path / "cached.inputs-hash"
    expected = resolve_for_test(metric)
    derived = Metric(
        name="derived_cached_trips", results=results, dependencies=[metric],
        planned_outputs=metric.planned_outputs, query={},
        compute=lambda: resolve_for_test(metric).with_columns(doubled=pl.col("trip_count") * 2),
    )
    derived.cache_path = tmp_path / "derived-cached.parquet"
    derived.hash_path = tmp_path / "derived-cached.inputs-hash"
    lane = results.explain(cached=metric, derived=derived, steps=results.tables.plan_steps(steps=2))["lanes"][0]
    assert lane["final_costs"] == "not needed"
    assert lane["inner_flow_diagnostics"] == "not needed"

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("A cached metric must not cause final costs to be built.")

    advance = PooledRunAsset._advance_pooled_run_step
    steps = []

    def record_step(coordinator, iteration, states, **kwargs):
        assert not kwargs["keep_inner_flows"]
        steps.append((iteration, len(coordinator.runs)))
        return advance(coordinator, iteration, states, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    values = results.get_all(cached=metric, derived=derived, steps=results.tables.plan_steps(steps=2))
    assert_frame_equal(values["cached"], expected)
    assert values["derived"]["doubled"].to_list() == (expected["trip_count"] * 2).to_list()
    assert steps == [(1, 2), (2, 2)]
    assert not values["steps"].collect().is_empty()
    values["steps"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_step_and_inner_flow_tables_do_not_build_final_costs(test_data, monkeypatch, tmp_path):
    """These tables use live step data and do not need post-update costs."""
    setup = make_setup(test_data)
    finalized = []
    finalize = PooledRunAsset._finalize_pooled_run

    def record_final(coordinator, *args, **kwargs):
        finalized.append(True)
        return finalize(coordinator, *args, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", record_final)

    def request_tables(results, include_final_costs):
        requests = {
            "steps": results.tables.plan_steps(steps=2),
            "costs": results.tables.costs(steps=2),
            "diagnostics": results.tables.step_metrics(steps=2),
            "search": results.tables.adaptive_search_diagnostics(),
            "transitions": results.tables.transitions(),
            "flows": results.tables.mnl_od_mode_flows(),
        }
        for name in ("trip_count", "travel_distance"):
            metric = getattr(results.metrics, name)(by_variable="mode", steps="all")
            metric.cache_path = tmp_path / f"{name}-{include_final_costs}.parquet"
            metric.hash_path = tmp_path / f"{name}-{include_final_costs}.hash"
            requests[name] = metric
        if include_final_costs:
            requests["final_costs"] = results.tables.costs()
        tables = results.get_all(**requests)
        values = {
            name: table if isinstance(table, pl.DataFrame) else table.collect()
            for name, table in tables.items()
        }
        for table in tables.values():
            if not isinstance(table, pl.DataFrame):
                table.close()
        return values

    actual = request_tables(_test_results(_test_model(setup,
        "weekday", scenarios=["default", "project"], replication=0,
    ),), False)
    assert finalized == []
    expected = request_tables(_test_results(_test_model(setup,
        "weekday", scenarios=["default", "project"], replication=0,
    ),), True)
    assert finalized == [True]
    for name, value in actual.items():
        keys = [column for column, dtype in value.schema.items() if dtype not in (pl.Float32, pl.Float64)]
        assert_frame_equal(value.sort(keys), expected[name].sort(keys),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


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


@pytest.mark.usefixtures("internal_asset_execution")
def test_rejected_checkpoint_is_rewritten_from_recomputed_state(test_data, monkeypatch, tmp_path):
    """An incomplete state must be recomputed and saved before it can be resumed."""
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, n_steps=1, record_events=True)
    setup.parameters.outputs.checkpoint_each_step = True
    first = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    run = _test_run(first, "weekday")
    run._execute()
    asset = run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    original = pl.read_parquet(asset.cache_path)
    asset.hash_path.unlink()
    event_path = run.iteration_state_assets[0].transition_events_asset.cache_path
    original_events = pl.read_parquet(event_path)
    event_path.unlink()

    # Reusing the same cohort is still a new execution. It must not keep
    # the previous execution's checkpoint-saved flags.
    run._execute()
    asset = run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    event_path = run.iteration_state_assets[0].transition_events_asset.cache_path
    assert_frame_equal(pl.read_parquet(asset.cache_path).sort(original.columns),
                       original.sort(original.columns), check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert pl.read_parquet(event_path).height == original_events.height
    asset.hash_path.unlink()
    event_path.unlink()

    second = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    second_run = _test_run(second, "weekday")
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is None
               for member in second_run.pooled_run.runs.values())
    second_run._execute()
    asset = second_run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    event_path = second_run.iteration_state_assets[0].transition_events_asset.cache_path
    assert_frame_equal(pl.read_parquet(asset.cache_path).sort(original.columns),
                       original.sort(original.columns), check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    rewritten_events = pl.read_parquet(event_path)
    assert rewritten_events.schema == original_events.schema
    assert rewritten_events.height == original_events.height
    third = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    third_run = _test_run(third, "weekday")
    assert third_run.pooled_run._prepare_checkpoint_resume() == 1
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is not None
               for member in third_run.pooled_run.runs.values())
    # Recheck files when execution starts, not just when the cohort is built.
    asset.hash_path.unlink()
    third_run._execute()
    asset = third_run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is None
               for member in third_run.pooled_run.runs.values())
    assert_frame_equal(pl.read_parquet(asset.cache_path).sort(original.columns),
                       original.sort(original.columns), check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


@pytest.mark.usefixtures("internal_asset_execution")
@pytest.mark.parametrize("record_events", [False, True])
def test_extended_run_reuses_checkpoint_before_a_future_cost_change(test_data, record_events, tmp_path, monkeypatch):
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, n_steps=1, record_events=record_events)
    setup.parameters.outputs.checkpoint_each_step = True
    zones = setup.population.inputs["transport_zones"]
    setup.modes[0] = mobility.CarMode(
        zones, generalized_cost_parameters=mobility.GeneralizedCostParameters(
            cost_of_distance=mobility.ParameterValue.by_step({1: 0.1, 3: 0.2}),
        ),
    )
    short = _test_model(setup, scenarios=["default", "project"])
    first = mobility.batch(rows=mobility.outputs.plan_steps(short, scenario="default", steps=1)).compute()["rows"]
    expected = first.collect()
    first.close()

    # A cost change first used after the saved step must not discard it.
    setup.modes[0] = mobility.CarMode(
        zones, generalized_cost_parameters=mobility.GeneralizedCostParameters(
            cost_of_distance=mobility.ParameterValue.by_step({1: 0.1, 3: 0.3}),
        ),
    )
    setup.parameters.run.n_steps = 2
    extended = _test_model(setup, scenarios=["default", "project"])
    batch = mobility.batch(rows=mobility.outputs.plan_steps(extended, scenario="default", steps=1))
    if record_events:
        pool = extended._coordinator.pool_for_replication(0)
        manifest_path = pool._checkpoint_manifest_path(1)
        manifest = json.loads(manifest_path.read_text())
        with pool._using_checkpoint_locations(manifest, 1):
            for run in pool.runs.values():
                event = run.iteration_state_assets[0].transition_events_asset
                assert not event.is_update_needed(), (event.cache_path, event.cache_path.exists(), event.inputs_hash, event.get_cached_hash())
    assert batch.explain()["pooled_runs"][0]["resume_step"] == 1
    result = batch.compute()["rows"]
    try:
        assert_frame_equal(result.collect(), expected)
    finally:
        result.close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_failed_checkpoint_replacement_preserves_previous_cohort(test_data, monkeypatch, tmp_path):
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, n_steps=1)
    setup.parameters.outputs.checkpoint_each_step = True
    original = _test_run(_test_model(setup, scenarios=["default", "project"]), scenario="default")
    original._execute()
    pool = original.pooled_run
    manifest_path = pool._checkpoint_manifest_path(1)
    manifest = manifest_path.read_bytes()
    state_paths = [path for run in pool.runs.values()
                   for asset in run.iterations.iteration(1).checkpoint_assets().values()
                   for path in ([asset.cache_path] if isinstance(asset.cache_path, Path)
                                else asset.cache_path.values())]
    old_files = {path: path.read_bytes() for path in state_paths}

    replacement = _test_run(_test_model(setup, scenarios=["default", "project"]), scenario="default")
    monkeypatch.setattr(replacement.pooled_run, "_find_checkpoint_resume", lambda **kwargs: 0)
    monkeypatch.setattr(replacement.pooled_run, "_write_checkpoint_manifest",
                        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("publication failed")))
    with pytest.raises(RuntimeError, match="publication failed"):
        replacement._execute()
    assert manifest_path.read_bytes() == manifest
    assert all(path.read_bytes() == content for path, content in old_files.items())
    restored = _test_run(_test_model(setup, scenarios=["default", "project"]), scenario="default")
    assert restored.pooled_run._prepare_checkpoint_resume() == 1


def test_unrequested_scenario_edit_during_checkpoint_cannot_publish(test_data, monkeypatch, tmp_path):
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    def write_road(path, end):
        path.write_text(json.dumps({
            "type": "FeatureCollection",
            "features": [{"type": "Feature", "properties": {},
                          "geometry": {"type": "LineString", "coordinates": [[1.25, 45.83], end]}}],
        }), encoding="utf-8")

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    baseline, project = tmp_path / "baseline.geojson", tmp_path / "project.geojson"
    write_road(baseline, [1.251, 45.831])
    write_road(project, [1.252, 45.832])
    setup = make_setup(test_data, n_steps=1)
    setup.parameters.outputs.checkpoint_each_step = True
    setup.modes[0].inputs["travel_costs"].inputs["speed_modifiers"].append(
        NewRoadModifier(mobility.ParameterValue.by_scenario(default=str(baseline), project=str(project)))
    )
    model = _test_model(setup, scenarios=["default", "project"])
    batch = mobility.batch(rows=mobility.outputs.plan_steps(model, scenario="default", steps=1))
    original_save = Run._save_checkpoint
    edited = []

    def edit_after_save(run, *args):
        original_save(run, *args)
        if not edited:
            write_road(project, [1.254, 45.834])
            edited.append(True)

    monkeypatch.setattr(Run, "_save_checkpoint", edit_after_save)
    with pytest.raises(RuntimeError, match="External input changed during execution"):
        batch.compute()
    assert edited and not list((tmp_path / "pooled-run-checkpoints").glob("*.json"))
    monkeypatch.setattr(Run, "_save_checkpoint", original_save)
    result = batch.compute()["rows"]
    try:
        assert result.collect().height > 0
    finally:
        result.close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_cohort_checkpoint_continuation_preserves_random_path(test_data, monkeypatch, tmp_path):
    """Resume both scenarios together without changing candidates or RNG state."""
    record_events = True
    checkpoint_folder = tmp_path / "checkpoints"

    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(
                run_inputs_hash=run_inputs_hash, is_weekday=is_weekday,
                base_folder=checkpoint_folder,
            )

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, record_events=record_events)
    setup.parameters.outputs.checkpoint_each_step = True
    observed = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, states, **kwargs):
        assets, next_states, search = advance(coordinator, iteration, states, **kwargs)
        observed.append((
            tuple(search["pool"].candidate_ids.iter_rows()),
            {key: (state.rng_state, state.current_plans.clone()) for key, state in next_states.items()},
        ))
        return assets, next_states, search

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    first = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    first_run = _test_run(first, "weekday")
    first_results = _test_results(first)
    first_metric = first_results.metrics.trip_count(by_variable="mode", steps="all")
    first_metric.cache_path = tmp_path / "first-metric.parquet"
    first_metric.hash_path = tmp_path / "first-metric.inputs-hash"
    baseline = resolve_for_test(first_metric)
    coordinator = first_run.pooled_run
    saved = [
        member.iterations.iteration(step).checkpoint_assets()["current_plans"].cache_path
        for member in coordinator.runs.values() for step in (1, 2)
    ]
    saved_times = [path.stat().st_mtime_ns for path in saved]
    assert coordinator._checkpoint_manifest_path(2).exists()

    resumed = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    resumed_run = _test_run(resumed, "weekday")
    assert resumed_run.pooled_run._prepare_checkpoint_resume() == 2
    assert all(asset.resume_checkpoint_loader is not None
               for member in resumed_run.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    resumed_metric = _test_results(resumed).metrics.trip_count(by_variable="mode", steps="all")
    resumed_metric.cache_path = tmp_path / "resumed-metric.parquet"
    resumed_metric.hash_path = tmp_path / "resumed-metric.inputs-hash"
    actual = resolve_for_test(resumed_metric)
    assert [path.stat().st_mtime_ns for path in saved] == saved_times
    assert all(asset._loaded_checkpoint for member in resumed_run.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    assert_frame_equal(actual, baseline, check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    final_only = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    final_run = _test_run(final_only, "weekday")
    final_metric = _test_results(final_only).metrics.trip_count(by_variable="mode", steps=2)
    final_metric.cache_path = tmp_path / "final-metric.parquet"
    final_metric.hash_path = tmp_path / "final-metric.inputs-hash"
    final_value = resolve_for_test(final_metric)
    assert_frame_equal(final_value, baseline.filter(pl.col("step") == 2),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    for member in final_run.pooled_run.runs.values():
        assert not member.iteration_state_assets[0]._loaded_checkpoint
        assert member.iteration_state_assets[1]._loaded_checkpoint
    # A resumed step loads its state directly; it does not regenerate the
    # shared candidate pool or call the normal step-advancement method.
    assert len(observed) == 2
    for step, (_, states) in enumerate(observed, start=1):
        for key, (rng, plans) in states.items():
            restored = resumed_run.pooled_run.runs[key].iterations.iteration(step).load_state()
            assert rng == restored.rng_state
            assert_frame_equal(plans.sort(plans.columns), restored.current_plans.sort(plans.columns),
                               check_exact=False, rel_tol=1e-12, abs_tol=1e-9)

    # A partially published step must be recomputed from the previous shared
    # checkpoint, even if another scenario's step-two files were saved.
    coordinator._checkpoint_manifest_path(2).unlink()
    next(iter(coordinator.runs.values())).iterations.iteration(2).checkpoint_assets()["current_plans"].hash_path.unlink()
    partial = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    partial_run = _test_run(partial, "weekday")
    partial_metric = _test_results(partial).metrics.trip_count(by_variable="mode", steps=2)
    partial_metric.cache_path = tmp_path / "partial-metric.parquet"
    partial_metric.hash_path = tmp_path / "partial-metric.inputs-hash"
    partial_value = resolve_for_test(partial_metric)
    assert_frame_equal(partial_value, baseline.filter(pl.col("step") == 2),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert all(member.iteration_state_assets[0]._loaded_checkpoint
               and not member.iteration_state_assets[1]._loaded_checkpoint
               for member in partial_run.pooled_run.runs.values())
    recomputed_ids, recomputed_states = observed.pop()
    assert recomputed_ids == observed[1][0]
    for key, (rng, plans) in recomputed_states.items():
        expected_rng, expected_plans = observed[1][1][key]
        assert rng == expected_rng
        assert_frame_equal(plans.sort(plans.columns), expected_plans.sort(expected_plans.columns),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)

    # A marker from this cohort cannot authorize a different scenario set.
    smaller = _test_run(_test_model(setup, "weekday", scenarios=["default"], replication=0), "weekday")
    assert smaller.pooled_run._prepare_checkpoint_resume() == 0
    assert all(asset.resume_checkpoint_loader is None for asset in smaller.iteration_state_assets)

    # Missing candidate or event files disable resume for every scenario.
    candidate_files = next(iter(coordinator.runs.values())).iterations.iteration(1).checkpoint_assets()["candidate_plan_steps"].cache_path
    membership_path = candidate_files["membership"]
    original_membership = membership_path.read_bytes()
    membership_path.unlink()
    missing_candidates = _test_run(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0), "weekday")
    assert missing_candidates.pooled_run._prepare_checkpoint_resume() == 0
    assert all(asset.resume_checkpoint_loader is None
               for member in missing_candidates.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    membership_path.write_bytes(original_membership)

    if record_events:
        event_path = next(iter(coordinator.runs.values())).iteration_state_assets[0].transition_events_asset.cache_path
        original_events = event_path.read_bytes()
        event_path.unlink()
        missing_events = _test_run(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0), "weekday")
        assert missing_events.pooled_run._prepare_checkpoint_resume() == 0
        assert all(asset.resume_checkpoint_loader is None
                   for member in missing_events.pooled_run.runs.values()
                   for asset in member.iteration_state_assets)
        event_path.write_bytes(original_events)

    # A missing file in one member must disable resume for the whole cohort.
    saved[0].unlink()
    incomplete = _test_run(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0), "weekday")
    assert incomplete.pooled_run._prepare_checkpoint_resume() == 0
    assert all(asset.resume_checkpoint_loader is None
               for member in incomplete.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    assert all(path.exists() for path in saved[1:])

    # A one-step run can be extended only if its saved cohort state matches
    # the first step of the independently executed two-step run.
    checkpoint_folder = tmp_path / "extended-checkpoints"
    short_setup = make_setup(test_data, n_steps=1, record_events=record_events)
    short_setup.parameters.outputs.checkpoint_each_step = True
    short_run = _test_run(_test_model(short_setup,
        "weekday", scenarios=["default", "project"], replication=0
    ), "weekday")
    short_run._execute()
    extended = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    extended_run = _test_run(extended, "weekday")
    assert extended_run.pooled_run._prepare_checkpoint_resume() == 1
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is not None
               and member.iteration_state_assets[1].resume_checkpoint_loader is None
               for member in extended_run.pooled_run.runs.values())
    extended_metric = _test_results(extended).metrics.trip_count(by_variable="mode", steps="all")
    extended_metric.cache_path = tmp_path / "extended-metric.parquet"
    extended_metric.hash_path = tmp_path / "extended-metric.inputs-hash"
    extended_values = resolve_for_test(extended_metric)
    assert_frame_equal(extended_values, baseline, check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    # The short run computes step 1, and the extended run restores step 1
    # before computing step 2. Neither resumed step regenerates candidates.
    assert len(observed) == 4
    for (ids, states), (other_ids, other_states) in zip(observed[:2], observed[2:]):
        assert ids == other_ids
        for key, (rng, plans) in states.items():
            other_rng, other_plans = other_states[key]
            assert rng == other_rng
            assert_frame_equal(plans.sort(plans.columns), other_plans.sort(other_plans.columns),
                               check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


@pytest.mark.usefixtures("internal_asset_execution")
def test_filtered_sensitivity_and_cached_metric_keep_full_cohort(test_data, monkeypatch, tmp_path):
    """A result view and a cache hit must not change shared candidate generation."""
    setup = make_setup(test_data, n_steps=1, sensitivity=True)
    cases = setup.sensitivity_cases
    assert len(cases) == 2 and cases[0] is None
    cohort = _test_model(setup,
        "weekday", scenarios=["default", "project"], sensitivity_cases=cases, replication=0
    )
    records = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, states, **kwargs):
        assert not kwargs["keep_inner_flows"]
        assets, next_states, search = advance(coordinator, iteration, states, **kwargs)
        records.append((
            {(run.scenario, run.sensitivity_case_id) for run in coordinator.runs.values()},
            tuple(search["pool"].candidate_ids.iter_rows()),
            {key: state.rng_state for key, state in next_states.items()},
        ))
        return assets, next_states, search

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    full = _test_results(cohort)
    full_metric = full.metrics.trip_count(by_variable="mode")
    full_metric.cache_path = tmp_path / "full-sensitivity.parquet"
    full_metric.hash_path = tmp_path / "full-sensitivity.inputs-hash"
    all_values = resolve_for_test(full_metric)

    selected = _test_results(cohort, scenarios=["project"], sensitivity_cases=[cases[1]])
    selected_metric = selected.metrics.trip_count(by_variable="mode")
    selected_metric.cache_path = tmp_path / "selected-sensitivity.parquet"
    selected_metric.hash_path = tmp_path / "selected-sensitivity.inputs-hash"
    selected_values = resolve_for_test(selected_metric)
    expected = all_values.filter(
        (pl.col("scenario") == "project") & (pl.col("sensitivity_case") == cases[1].case_id)
    )
    assert_frame_equal(selected_values, expected, check_exact=False, rel_tol=1e-12, abs_tol=1e-9)

    # The already cached metric is not a reason to remove cohort members when
    # another output still needs the simulation.
    trace_path = tmp_path / "cached-and-live-trace.jsonl"
    monkeypatch.setenv("MOBILITY_SIMULATION_TRACE", str(trace_path))
    assert_frame_equal(selected.get_all(cached=selected_metric)["cached"], selected_values)
    assert not trace_path.exists()
    outputs = selected.get_all(
        cached=selected_metric,
        steps=selected.tables.plan_steps(columns=["scenario", "sensitivity_case", "mode"]),
    )
    assert_frame_equal(outputs["cached"], selected_values)
    table = outputs["steps"].collect()
    outputs["steps"].close()
    assert set(table["scenario"].unique()) == {"project"}
    assert set(table["sensitivity_case"].unique()) == {cases[1].case_id}
    trace = [json.loads(line) for line in trace_path.read_text().splitlines()]
    assert sum(row["operation"] == "coordinated run" for row in trace) == 1
    assert len(records) == 3
    expected_members = {
        (scenario, case_id)
        for scenario in ("default", "project") for case_id in ("base", cases[1].case_id)
    }
    assert all(members == expected_members for members, _, _ in records)
    assert records[0][1:] == records[1][1:] == records[2][1:]


@pytest.mark.usefixtures("internal_asset_execution")
def test_other_member_checkpoint_identity_tracks_sensitivity_variation(test_data, monkeypatch):
    """Only the expanded case changes; every member's shared identity must change."""
    setup = make_setup(test_data, n_steps=1)

    def identities(change):
        case = mobility.SensitivityValue.relative(3.0, [change], name="cost").cases()[0]
        monkeypatch.setattr("mobility.runtime.scenarios._collect_sensitivity_cases", lambda *args: [None, case])
        model = PopulationGroupDayTrips(
            population=setup.population, modes=setup.modes, activities=setup.activities,
            surveys=setup.surveys, parameters=setup.parameters,
            scenarios=[Scenario(name="default"), Scenario(name="project")],

        )
        run = _test_run(model, scenario="project")
        variant = next(item for item in model.expanded_scenarios
                       if item.name == "project" and item.sensitivity_case_id == "cost_1")
        return variant.scenario_id, run.iterations.run_inputs_hash

    low, high = identities(-0.2), identities(-0.3)
    assert low[0] == high[0]
    assert low[1] != high[1]


def test_display_changes_reuse_simulation_cache_and_render_new_labels(test_data, monkeypatch):
    setup = make_setup(test_data, n_steps=1)

    def model(title, label, variation_label):
        car = mobility.CarMode(
            setup.population.transport_zones,
            generalized_cost_parameters=mobility.GeneralizedCostParameters(
                cost_constant=mobility.SensitivityValue.relative(
                    3.0, [-0.2], name="cost", label=label, labels=[variation_label],
                ),
            ),
        )
        return PopulationGroupDayTrips(
            population=setup.population, modes=[car], activities=setup.activities,
            surveys=setup.surveys, parameters=setup.parameters,
            scenarios=[Scenario(name="default", title=title)],

        )

    first = model("Original scenario", "Original cost", "Original change")
    mobility.batch(plot=mobility.outputs.trip_count(
        first, by_variable="mode", output="plot", show_sensitivity=True,
    )).compute()
    second = model("Updated scenario", "Updated cost", "Updated change")
    monkeypatch.setattr(
        PooledRunAsset, "_advance_pooled_run_step",
        lambda *args, **kwargs: pytest.fail("Display changes must reuse the simulation cache"),
    )
    figure = mobility.batch(plot=mobility.outputs.trip_count(
        second, by_variable="mode", output="plot", show_sensitivity=True,
    )).compute()["plot"]
    names = [trace.name for trace in figure.data]
    assert any("Updated scenario" in name for name in names)
    assert any("Updated cost" in name and "Updated change" in name for name in names)


@pytest.mark.usefixtures("internal_asset_execution")
def test_scenario_declaration_order_preserves_seeded_states_and_rng(test_data):
    setup = make_setup(test_data, n_steps=1, sensitivity=True)

    def run(names):
        model = PopulationGroupDayTrips(
            population=setup.population, modes=setup.modes, activities=setup.activities,
            surveys=setup.surveys, parameters=setup.parameters,
            scenarios=[Scenario(name=name) for name in names],

        )
        ids = sorted((item.scenario_id, item.name, item.sensitivity_case_id)
                     for item in model.expanded_scenarios)
        coordinator = _test_run(model).pooled_run
        states = resolve_for_test(coordinator).final_states_by_run_key
        return ids, {key: (state.rng_state, state.current_plans.clone())
                     for key, state in states.items()}

    first_ids, first = run(["default", "project"])
    second_ids, second = run(["project", "default"])
    assert first_ids == second_ids
    assert first.keys() == second.keys()
    for key in first:
        assert first[key][0] == second[key][0]
        plans = first[key][1]
        assert_frame_equal(plans.sort(plans.columns), second[key][1].sort(plans.columns))


@pytest.mark.usefixtures("internal_asset_execution")
def test_filtered_result_view_reuses_model_member_ids(test_data):
    model = make_setup(test_data, n_steps=1, sensitivity=True)
    selected = next(item for item in model.expanded_scenarios
                    if item.name == "project" and item.sensitivity_case is not None)
    view = _test_results(model, scenarios=["project"], sensitivity_cases=[selected.sensitivity_case])
    assert view.expanded_scenarios == (selected,)
    assert view.expanded_scenarios[0] is selected
    assert view.run_contexts[0].scenario_context.scenario_id == selected.scenario_id


@pytest.mark.usefixtures("internal_asset_execution")
def test_activity_parameters_resolved_once_per_run_step(test_data, monkeypatch):
    setup = make_setup(test_data, n_steps=2)
    observed = []
    resolve = HomeActivity.get_parameters_for_iteration

    def record(activity, iteration, scenario=None):
        observed.append(iteration)
        return resolve(activity, iteration, scenario=scenario)

    monkeypatch.setattr(HomeActivity, "get_parameters_for_iteration", record)
    model = _test_model(setup, scenarios=["default"])
    _test_run(model)
    # Initial state needs step one, followed by one resolution per modeled step.
    assert observed == [1, 1, 2]


def test_shared_batch_plans_two_steps_and_independent_costs(test_data, monkeypatch):
    from mobility.transport.costs.transport_costs import TransportCosts

    setup = make_setup(test_data, n_steps=3)
    project = next(item for item in setup.expanded_scenarios if item.name == "project")
    cost_key = asset_graph_key(TransportCosts(setup.modes).for_iteration(1, scenario=project))
    cost_builds = []
    step_advances = []
    original_cost_build = TransportCosts.create_and_get_asset
    original_advance = PooledRunAsset._advance_pooled_run_step

    def record_cost_build(asset):
        cost_builds.append(asset_graph_key(asset))
        return original_cost_build(asset)

    def record_advance(pool, step, *args, **kwargs):
        step_advances.append((step, len(pool.runs)))
        return original_advance(pool, step, *args, **kwargs)

    monkeypatch.setattr(TransportCosts, "create_and_get_asset", record_cost_build)
    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_advance)
    monkeypatch.setattr(Metric, "is_update_needed", lambda self: True)
    source = mobility.outputs.trip_count(setup, scenario="project", steps=1, by_variable="mode")
    other = mobility.outputs.travel_time(setup, scenario="project", steps=2, by_variable="mode")
    costs = mobility.outputs.transport_costs(setup, scenario="project", steps=1)
    batch = mobility.batch(trips=source, time=other, costs=costs)
    standalone_costs = mobility.batch(costs=costs).compute()["costs"]
    assert step_advances == []
    assert standalone_costs["scenario"].unique().to_list() == ["project"]
    cost_builds.clear()
    before = batch.explain()
    assert cost_builds == []
    assert step_advances == []
    if "fallback_reason" not in before:
        assert set(before["simulation_plans"][0]["outputs"]) == {"trips", "time"}
    assert before["simulation_plans"][0]["lanes"][0]["cohort"] == [
        {"scenario": "default", "sensitivity_case": "base"},
        {"scenario": "project", "sensitivity_case": "base"},
    ]
    result = batch.compute()
    assert step_advances == [(1, 2), (2, 2)]
    assert cost_builds.count(cost_key) == 1
    assert result["costs"]["scenario"].unique().to_list() == ["project"]
    step_advances.clear()
    alone = mobility.batch(trips=source).compute()["trips"]
    assert_frame_equal(alone, result["trips"])
    assert step_advances == [(1, 2)]


def test_batch_restores_early_step_from_complete_cohort_checkpoint(test_data, monkeypatch):
    setup = make_setup(test_data, n_steps=2)
    parameters = setup.parameters.model_copy(deep=True)
    parameters.outputs.checkpoint_each_step = True
    parameters.outputs.cache_step_events = True
    model = PopulationGroupDayTrips(
        population=setup.population, modes=setup.modes, activities=setup.activities,
        surveys=setup.surveys, scenarios=list(setup.scenario_definitions.values()), parameters=parameters,
    )
    first = mobility.outputs.plan_steps(model, scenario="project", steps=1)
    last = mobility.outputs.plan_steps(model, scenario="project", steps=2)
    events = mobility.outputs.transitions(model, scenario="project", steps=1)
    advances = []
    original_advance = PooledRunAsset._advance_pooled_run_step

    def record_advance(pool, step, *args, **kwargs):
        advances.append(step)
        return original_advance(pool, step, *args, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_advance)
    model.remove()
    initial = mobility.batch(first=first, last=last, events=events).compute()
    first_rows = initial["first"].collect()
    last_rows = initial["last"].collect()
    event_rows = initial["events"].collect()
    initial["events"].close()
    initial["first"].close()
    initial["last"].close()
    assert advances == [1, 2]
    advances.clear()
    batch = mobility.batch(first=first, last=last, events=events)
    pool_plan = batch.explain()["pooled_runs"][0]
    assert pool_plan["resume_step"] == 2
    assert pool_plan["restore_steps"] == [1, 2]
    assert pool_plan["advance_steps"] == []
    resumed = batch.compute()
    assert advances == []
    assert_frame_equal(resumed["first"].collect(), first_rows)
    assert_frame_equal(resumed["last"].collect(), last_rows)
    assert_frame_equal(resumed["events"].collect(), event_rows)
    resumed["events"].close()
    resumed["first"].close()
    resumed["last"].close()

    # A missing early event artifact invalidates the whole-cohort checkpoint.
    pool = model._coordinator.pool_for_replication(0)
    next(iter(pool.runs.values())).iteration_state_assets[0].transition_events_asset.cache_path.unlink()
    assert batch.explain()["pooled_runs"][0]["resume_step"] == 0
    replayed = batch.compute()
    assert advances == [1, 2]
    assert_frame_equal(replayed["events"].collect(), event_rows, check_row_order=False)
    for value in replayed.values():
        value.close()


def test_shared_batch_benchmark(test_data, monkeypatch):
    """Record a small repeatable comparison when explicitly requested."""
    import os
    import threading
    import time
    import mobility.trips.group_day_trips.results.simulation_runner as runner_module
    from mobility.runtime.temporary import managed_temporary_disk_usage
    from mobility.transport.costs.transport_costs import TransportCosts

    if os.environ.get("MOBILITY_RUN_BATCH_BENCHMARK") != "1":
        pytest.skip("Set MOBILITY_RUN_BATCH_BENCHMARK=1 to measure the batch.")
    psutil = pytest.importorskip("psutil")
    sample_size = int(os.environ.get("MOBILITY_BATCH_BENCHMARK_SAMPLE", "10"))
    setup = make_setup({**test_data, "population_sample_size": sample_size}, n_steps=3)
    resolve_for_test(setup.population)  # Prepare population files before measuring either path.
    project = next(item for item in setup.expanded_scenarios if item.name == "project")
    advances = []
    builds = []
    events = []
    original_release = runner_module.release_scoped_run_tables
    original_advance = PooledRunAsset._advance_pooled_run_step
    original_build = TransportCosts.create_and_get_asset

    def record_advance(pool, step, *args, **kwargs):
        advances.append(step)
        events.append(("advance", step))
        return original_advance(pool, step, *args, **kwargs)

    def record_build(asset):
        builds.append(asset_graph_key(asset))
        return original_build(asset)

    def record_release(step, *args, **kwargs):
        events.append(("release", step))
        return original_release(step, *args, **kwargs)

    monkeypatch.setattr(runner_module, "release_scoped_run_tables", record_release)
    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_advance)
    monkeypatch.setattr(TransportCosts, "create_and_get_asset", record_build)
    monkeypatch.setattr(Metric, "is_update_needed", lambda self: True)
    source = mobility.outputs.trip_count(setup, scenario="project", steps=1, by_variable="mode")
    time_output = mobility.outputs.travel_time(setup, scenario="project", steps=2, by_variable="mode")
    cost_output = mobility.outputs.transport_costs(setup, scenario="project", steps=1)
    batch = mobility.batch(trips=source, time=time_output, costs=cost_output)

    def measure(label, function):
        process = psutil.Process()
        stop = threading.Event()
        peak = {"rss": process.memory_info().rss, "temporary": managed_temporary_disk_usage()}
        starting_temporary = peak["temporary"]

        def sample():
            while not stop.wait(0.02):
                peak["rss"] = max(peak["rss"], process.memory_info().rss)
                peak["temporary"] = max(peak["temporary"], managed_temporary_disk_usage())

        advances.clear()
        builds.clear()
        events.clear()
        thread = threading.Thread(target=sample, daemon=True)
        thread.start()
        start = time.perf_counter()
        try:
            result = function()
        finally:
            elapsed = time.perf_counter() - start
            stop.set()
            thread.join()
        assert events.index(("advance", 1)) < events.index(("release", 1)) < events.index(("advance", 2))
        print(f"BATCH_BENCHMARK {label} elapsed_s={elapsed:.3f} peak_rss_bytes={peak['rss']} "
              f"peak_temporary_bytes={peak['temporary']} "
              f"temporary_growth_bytes={max(0, peak['temporary'] - starting_temporary)} "
              f"cost_builds={len(builds)} steps={list(advances)} sample={sample_size}")
        return result

    def existing():
        requests = {
            "trips": setup._planner._metric_builder.trip_count(steps=1, by_variable="mode", scenarios="project"),
            "time": setup._planner._metric_builder.travel_time(steps=2, by_variable="mode", scenarios="project"),
        }
        values = setup._planner._execute_requests(requests, publish=False)
        values["costs"] = resolve_for_test(TransportCosts(setup.modes).for_iteration(1, scenario=project))
        return values

    path = os.environ.get("MOBILITY_BATCH_BENCHMARK_PATH", "both")
    if path == "existing":
        measure("existing", existing)
    elif path == "batch":
        measure("batch", batch.compute)
    elif path == "both":
        baseline = measure("existing", existing)
        result = measure("batch", batch.compute)
        assert_frame_equal(baseline["trips"], result["trips"])
        assert_frame_equal(baseline["time"], result["time"])
    else:
        raise ValueError("MOBILITY_BATCH_BENCHMARK_PATH must be existing, batch or both.")


def test_batch_rebinds_changed_input_from_unselected_scenario(test_data, tmp_path):
    def write_road(path, end):
        path.write_text(json.dumps({
            "type": "FeatureCollection",
            "features": [{"type": "Feature", "properties": {},
                          "geometry": {"type": "LineString", "coordinates": [[1.25, 45.83], end]}}],
        }), encoding="utf-8")

    baseline = tmp_path / "baseline.geojson"
    project = tmp_path / "project.geojson"
    write_road(baseline, [1.251, 45.831])
    write_road(project, [1.252, 45.832])
    setup = make_setup(test_data, n_steps=1, n_replications=2)
    setup.modes[0].inputs["travel_costs"].inputs["speed_modifiers"].append(
        NewRoadModifier(mobility.ParameterValue.by_scenario(
            default=str(baseline), project=str(project),
        ))
    )
    model = _test_model(setup, scenarios=["default", "project"])
    batch = mobility.batch(trips=mobility.outputs.trip_count(model, scenario="default", steps=1,
                                                             per_replication=True))
    batch.compute()
    old_pools = dict(model._coordinator.pools)
    old_default_cost = old_pools[0].runs[0].iteration_transport_cost_assets[0].transport_costs.inputs_hash
    write_road(project, [1.254, 45.834])
    preview = batch.explain()
    assert next(item for item in preview["external_sources"] if item["path"] == str(project))["changed"]
    assert model._coordinator.pools == old_pools
    result = batch.compute()["trips"]
    assert result["replication"].unique().sort().to_list() == [0, 1]
    assert all(model._coordinator.pools[index] is not old_pools[index] for index in (0, 1))
    assert [model._coordinator.pools[index].runs[0].parameters.run.seed for index in (0, 1)] == [108, 109]
    assert model._coordinator.pools[0].runs[0].iteration_transport_cost_assets[0].transport_costs.inputs_hash == old_default_cost
    new_pools = dict(model._coordinator.pools)
    assert_frame_equal(batch.compute()["trips"], result)
    assert model._coordinator.pools == new_pools


def test_batch_rebinds_future_gtfs_input_from_unselected_scenario(test_data, tmp_path, monkeypatch):
    from mobility.transport.modes.public_transport.gtfs.gtfs_data import GTFSData
    from mobility.transport.modes.public_transport.gtfs.gtfs_router import GTFSRouter

    def service(name, destination):
        builder = mobility.GTFSBuilder(name, name, name, name, "bus", name)
        builder.add_stops({"a": [1.25, 45.83], "b": destination})
        builder.add_line([("a", "b", 300)], start_time=6 * 3600,
                         end_time=9 * 3600, period=900)
        return builder

    baseline = tmp_path / "baseline.zip"
    project = tmp_path / "project.zip"
    service("base", [1.27, 45.84]).write_zip(baseline)
    project_service = service("project", [1.28, 45.85])
    project_service.write_zip(project)
    setup = make_setup(test_data, n_steps=1, n_replications=2)
    zones = setup.population.inputs["transport_zones"]
    walk = mobility.WalkMode(zones)
    public_transport = mobility.PublicTransportMode(
        zones, first_leg_mode=walk, last_leg_mode=walk,
        routing_parameters=mobility.PublicTransportRoutingParameters(
            gtfs_source="files", gtfs_files=mobility.ParameterValue.by_scenario_and_step(
                default=[str(baseline)], project={1: [str(baseline)], 2: [str(baseline), str(project)]},
            ),
        ),
    )
    setup.modes.extend([walk, public_transport])
    model = _test_model(setup, scenarios=["default", "project"])
    batch = mobility.batch(trips=mobility.outputs.trip_count(model, scenario="default", steps=1,
                                                             per_replication=True))
    original_hash = GTFSData.file_sha256

    def reject_user_file_hash(path):
        assert Path(path) not in {baseline, project}
        return original_hash(path)

    monkeypatch.setattr(GTFSData, "file_sha256", reject_user_file_hash)
    built_timetables = []
    original_build = GTFSRouter.create_and_get_asset

    def record_timetable(router):
        built_timetables.append(router.inputs["gtfs_files"])
        return original_build(router)

    monkeypatch.setattr(GTFSRouter, "create_and_get_asset", record_timetable)
    batch.compute()
    assert all(str(project) not in (paths or []) for paths in built_timetables)
    old_pools = dict(model._coordinator.pools)
    project_service.add_line([("a", "b", 240)], start_time=10 * 3600,
                             end_time=11 * 3600, period=600)
    project_service.write_zip(project)
    preview = batch.explain()
    assert next(item for item in preview["external_sources"] if item["path"] == str(project))["changed"]
    assert model._coordinator.pools == old_pools
    result = batch.compute()["trips"]
    assert result["replication"].unique().sort().to_list() == [0, 1]
    assert all(model._coordinator.pools[index] is not old_pools[index] for index in (0, 1))


@pytest.mark.parametrize("pt_first", [False, True])
def test_fresh_preview_reports_local_files_when_other_inputs_are_unresolved(test_data, tmp_path, pt_first):
    road = tmp_path / "project.geojson"
    road.write_text("geometry", encoding="utf-8")
    setup = make_setup(test_data, n_steps=1)
    setup.modes[0].inputs["travel_costs"].inputs["speed_modifiers"].append(NewRoadModifier(str(road)))
    zones = setup.population.inputs["transport_zones"]
    walk = mobility.WalkMode(zones)
    public_transport = mobility.PublicTransportMode(
        zones, first_leg_mode=walk, last_leg_mode=walk,
        routing_parameters=mobility.PublicTransportRoutingParameters(
            gtfs_reference_date="2026-01-01", gtfs_sources_folder=tmp_path / "gtfs",
        ),
    )
    setup.modes.insert(0 if pt_first else len(setup.modes), public_transport)
    model = _test_model(setup, scenarios=["default", "project"])
    batch = mobility.batch(trips=mobility.outputs.trip_count(model, scenario="default", steps=1))
    before = set(tmp_path.rglob("*"))
    preview = batch.explain()
    assert str(road) in {item["path"] for item in preview["external_sources"]}
    assert set(tmp_path.rglob("*")) == before


def test_batch_preview_leaves_empty_project_untouched(test_data, tmp_path, monkeypatch):
    setup = make_setup(test_data, n_steps=2)
    project = tmp_path / "not-yet-created"
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(project))
    trips = mobility.outputs.trip_count(setup, scenario="project", steps=1)
    request = mobility.batch(trips=trips)
    first = request.explain()
    richer = mobility.batch(renamed=trips,
                            time=mobility.outputs.travel_time(setup, scenario="project", steps=2))
    second = richer.explain()
    if not setup._coordinator.pools:
        assert first.get("fallback_reason")
        assert second.get("fallback_reason")
    assert not project.exists()


def test_batch_runs_replications_in_order_with_their_seeds(test_data, monkeypatch):
    from mobility.transport.costs.transport_costs import TransportCosts

    setup = make_setup(test_data, n_steps=1, n_replications=2)
    observed = []
    selections = []
    original_advance = PooledRunAsset._advance_pooled_run_step
    original_select = TransportCosts.for_iteration

    def record_advance(pool, step, *args, **kwargs):
        members = list(pool.runs.values())
        observed.append((members[0].replication, members[0].parameters.run.seed, len(members), step))
        return original_advance(pool, step, *args, **kwargs)

    def record_select(costs, iteration, scenario=None):
        selections.append((scenario.name, iteration))
        return original_select(costs, iteration, scenario=scenario)

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_advance)
    monkeypatch.setattr(TransportCosts, "for_iteration", record_select)
    monkeypatch.setattr(Metric, "is_update_needed", lambda self: True)
    request = mobility.batch(trips=mobility.outputs.trip_count(
        setup, scenario="project", steps=1, per_replication=True,
    ))
    preview = request.explain()
    lanes = (preview["pooled_runs"] if preview["pooled_runs"] else
             preview["simulation_plans"][0]["lanes"])
    assert [lane["seed"] for lane in lanes] == [108, 109]
    assert sorted(selections) == [(scenario, step) for scenario in ("default", "project") for step in (1, 2)]
    selections.clear()
    result = request.compute()["trips"]
    assert result["replication"].unique().sort().to_list() == [0, 1]
    assert observed == [(0, 108, 2, 1), (1, 109, 2, 1)]
    assert sorted(selections) == [(scenario, step) for scenario in ("default", "project") for step in (1, 2)]


def test_warm_batch_inspects_each_replication_checkpoint_once(test_data, monkeypatch):
    setup = make_setup(test_data, n_steps=1, n_replications=2)
    setup.parameters.outputs.checkpoint_each_step = True
    model = _test_model(setup)
    batch = mobility.batch(rows=mobility.outputs.plan_steps(model, steps=1))
    first = batch.compute()["rows"]
    first.close()
    checks = []
    original = PooledRunAsset._find_checkpoint_resume

    def count(pool, **kwargs):
        checks.append(next(iter(pool.runs.values())).replication)
        return original(pool, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_find_checkpoint_resume", count)
    batch.explain()
    assert sorted(checks) == [0, 1]
    checks.clear()
    result = batch.compute()["rows"]
    try:
        assert result.collect().height > 0
        assert sorted(checks) == [0, 1]
    finally:
        result.close()


def test_cache_policy_cold_and_warm_measurement(test_data, tmp_path, monkeypatch):
    """Measure the same mixed batch with an empty and then populated project cache."""
    import os
    import threading
    import time
    from collections import Counter
    from mobility.runtime.assets.cache_policy import CachePolicy
    from mobility.runtime.assets.resolver import AssetResolver
    from mobility.runtime.temporary import managed_temporary_disk_usage

    if os.environ.get("MOBILITY_RUN_CACHE_BENCHMARK") != "1":
        pytest.skip("Set MOBILITY_RUN_CACHE_BENCHMARK=1 to measure cache reuse.")
    psutil = pytest.importorskip("psutil")
    project = tmp_path / "project"
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(project))
    from mobility.spatial.osm.geofabrik_extract import GeofabrikExtract
    monkeypatch.setattr(
        GeofabrikExtract, "create_and_get_asset",
        lambda self: pytest.fail("The measurement requires an already cached OSM extract."),
    )
    setup = make_setup({**test_data, "population_sample_size": 10}, n_steps=2)
    batch = mobility.batch(
        trips=mobility.outputs.trip_count(setup, scenario="project", steps=1, by_variable="mode"),
        travel_time=mobility.outputs.travel_time(setup, scenario="project", steps=2, by_variable="mode"),
        costs=mobility.outputs.transport_costs(setup, scenario="project", steps=1),
    )
    builds = Counter()
    persistent_bytes = [0]
    rebuild = AssetResolver._rebuild_asset
    resolve_memory = AssetResolver.get_in_memory_asset

    def record_rebuild(resolver, asset, *args, **kwargs):
        result = rebuild(resolver, asset, *args, **kwargs)
        builds[type(asset).__name__] += 1
        if getattr(asset, "cache_policy", None) is CachePolicy.PERSISTENT:
            paths = asset.cache_path.values() if isinstance(asset.cache_path, dict) else [asset.cache_path]
            persistent_bytes[0] += sum(path.stat().st_size for path in paths if path.is_file())
            if asset.hash_path.is_file():
                persistent_bytes[0] += asset.hash_path.stat().st_size
        return result

    def record_memory(resolver, asset, compute, **kwargs):
        def counted():
            # File-backed temporary assets are counted by the file builder.
            if not isinstance(asset, FileAsset):
                builds[type(asset).__name__] += 1
            return compute()
        return resolve_memory(resolver, asset, counted, **kwargs)

    monkeypatch.setattr(AssetResolver, "_rebuild_asset", record_rebuild)
    monkeypatch.setattr(AssetResolver, "get_in_memory_asset", record_memory)

    def measure(label):
        process = psutil.Process()
        stop = threading.Event()
        peak = {"rss": process.memory_info().rss, "temporary": managed_temporary_disk_usage()}

        def sample():
            while not stop.wait(0.02):
                peak["rss"] = max(peak["rss"], process.memory_info().rss)
                peak["temporary"] = max(peak["temporary"], managed_temporary_disk_usage())

        builds.clear()
        persistent_bytes[0] = 0
        thread = threading.Thread(target=sample, daemon=True)
        thread.start()
        start = time.perf_counter()
        try:
            result = batch.compute()
        finally:
            elapsed = time.perf_counter() - start
            stop.set()
            thread.join()
        print(f"CACHE_POLICY_MEASUREMENT {label} elapsed_s={elapsed:.3f} "
              f"peak_rss_bytes={peak['rss']} peak_temporary_bytes={peak['temporary']} "
              f"persistent_artifact_bytes={persistent_bytes[0]} builds={dict(builds)}")
        return result

    cold = measure("cold")
    warm = measure("warm")
    assert_frame_equal(cold["trips"], warm["trips"])
    assert_frame_equal(cold["travel_time"], warm["travel_time"])
    assert_frame_equal(cold["costs"], warm["costs"])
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
