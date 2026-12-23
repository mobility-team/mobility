import json
from pathlib import Path

import pytest
from polars.testing import assert_frame_equal

import mobility
from batch_test_support import resolve_for_test
from cohort_support import make_setup, _test_model
from mobility.runtime.assets.graph import asset_graph_key
from mobility.transport.graphs.modified.modifiers.speed_modifier import NewRoadModifier
from mobility.trips.group_day_trips import PopulationGroupDayTrips
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.results.assets.metric import Metric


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
