import json
from types import SimpleNamespace

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import mobility
import mobility.runtime.assets.dag_ui as dag_ui
from batch_test_support import batch_for_model
from batch_test_support import output_templates as day_trip_outputs
from batch_test_support import resolve_for_test
from cohort_support import _TestResultScope, make_setup, _test_model, _test_run, _test_results
from mobility.activities import HomeActivity
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.scenarios import Scenario
from mobility.transport.graphs.modified.modifiers.speed_modifier import NewRoadModifier
from mobility.trips.group_day_trips import (
    GroupDayTripsParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.results.assets.metric import Metric


def test_result_scope_exposes_model_replication_seeds():
    parameters = GroupDayTripsParameters(run=GroupDayTripsRunParameters(seeds=[108, 109]))
    model = SimpleNamespace(parameters=parameters)
    scope = _TestResultScope(
        model=model, run=lambda *args, **kwargs: None, day_type="weekday",
        expanded_scenarios=[Scenario(name="default")], n_replications=2,
    )
    assert scope.parameters is parameters
    assert [scope.parameters.run.seed_for_replication(replication) for replication in scope.replications] == [108, 109]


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
