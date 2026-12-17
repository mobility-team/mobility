from types import SimpleNamespace

import pytest

from mobility.runtime.scenarios import Scenario
from mobility.trips.group_day_trips.core.coordinator import GroupDayTripsCoordinator
from mobility.trips.group_day_trips.core.group_day_trips import DayType


def make_coordinator():
    scenario = Scenario(name="default")._for_case(None, 0)
    model = SimpleNamespace(
        population=object(), modes=[], activities=[], surveys=[], parameters={},
        scenarios=["default"], scenario_definitions={"default": scenario},
        expanded_scenarios=(scenario,), day_type="weekday", replications=[0, 1],
        sensitivity_cases=[None],
    )
    created = []
    removed = []

    def build_pool(setup, parameters, day_type, scenarios, replication):
        created.append(replication)
        run = SimpleNamespace(remove=lambda: removed.append(replication))
        return SimpleNamespace(runs={0: run})

    return model, GroupDayTripsCoordinator(model, build_pool, DayType), created, removed


def test_coordinator_reuses_pools_and_removes_all_replications():
    model, coordinator, created, removed = make_coordinator()
    run = coordinator.run_for_scenario("weekday", replication=0)
    assert coordinator.run_for_scenario("weekday", replication=0) is run
    assert created == [0]

    coordinator.remove()
    assert created == [0, 1]
    assert removed == [0, 1]
    assert not coordinator.pools
    assert coordinator.run_for_scenario("weekday", replication=0) is not run


def test_coordinator_clears_run_contexts_and_rejects_changed_inputs():
    model, coordinator, created, removed = make_coordinator()
    contexts = coordinator.run_contexts
    assert coordinator.run_contexts[0] is contexts[0]
    coordinator.remove()
    assert coordinator.run_contexts[0] is not contexts[0]

    model.population = object()
    with pytest.raises(ValueError, match="simulation scope has changed"):
        coordinator.run_contexts


def test_cached_metric_checks_every_member_of_the_selected_pool(monkeypatch, tmp_path):
    import polars as pl

    from mobility.runtime.assets.external_file import ExternalFile
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.results.assets.metric import Metric
    from mobility.trips.group_day_trips.results.simulation_runner import SimulationRunner

    path = tmp_path / "other-member.gpkg"
    path.write_bytes(b"first")
    source = ExternalFile(path).bind_for_execution()
    selected = SimpleNamespace(iteration_cost_inputs=())
    other = SimpleNamespace(iteration_cost_inputs=(InMemoryAsset({"source": source}),))
    selected.pooled_run = SimpleNamespace(runs={0: selected, 1: other})
    path.write_bytes(b"changed contents")
    results = SimpleNamespace(
        replications=[0], run_contexts=[SimpleNamespace(run=selected)],
    )
    metric = Metric(name="cached", results=results, dependencies=[], query={}, compute=pl.DataFrame)
    monkeypatch.setattr(metric, "is_update_needed", lambda: False)
    resolver = SimpleNamespace(
        prepare_upstream_assets=lambda request: None,
        get=lambda request: pl.DataFrame({"value": [1]}),
     _get=lambda request: pl.DataFrame({"value": [1]}))
    with pytest.raises(RuntimeError, match="changed during execution"):
        SimulationRunner(requests=[metric], resolver=resolver).execute()
