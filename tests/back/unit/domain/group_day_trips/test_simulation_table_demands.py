from types import SimpleNamespace

import pytest

from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.trips.group_day_trips.results.assets.scoped_tables import ScopedRunTable
from mobility.trips.group_day_trips.results.simulation_runner import SimulationRunner


@pytest.mark.parametrize("name,final", [
    ("plans", False), ("plan_steps", True), ("costs", True),
    ("transitions", False), ("mnl_od_mode_flows", False),
    ("iteration_metrics", False),
    ("adaptive_search_diagnostics", False),
])
def test_scoped_table_declares_its_simulation_requirements(name, final):
    """The planner and executor use the same named table requirements."""
    run = SimpleNamespace(parameters=SimpleNamespace(run=SimpleNamespace(n_steps=2)))
    run._table_asset = lambda *args, **kwargs: InMemoryAsset({"name": name})
    context = SimpleNamespace(run=run, scenario="default", sensitivity_case_id="base",
                              day_type="weekday", replication=0)
    table = ScopedRunTable(table_name=name, run_contexts=[context], iterations="last")
    assert table.simulation_demand.steps == (2,)
    assert table.simulation_demand.artifacts == (name,)
    assert SimulationRunner._final_requirements([table], 2) == (final, name == "mnl_od_mode_flows")


def test_output_declares_when_it_uses_a_simulation_coordinator():
    """Independent outputs do not bind simulation inputs during preview."""
    from mobility.outputs import (AssetOutput, ConfiguredOutput, ParametersOutput,
                                  SurveyReferencePopulationCoverageOutput, TableOutput,
                                  TransportCostsOutput, UsualWorkplaceComparisonOutput)
    from mobility.trips.group_day_trips.results.assets.metric import Metric

    model = object()
    assert TableOutput("plan_steps", model, {}).simulation_models() == (model,)
    assert ConfiguredOutput("trip_count", model, {}).simulation_models() == (model,)
    assert UsualWorkplaceComparisonOutput("workplaces", model, {}).simulation_models() == (model,)
    assert ParametersOutput("parameters", model, {}).simulation_models() == ()
    assert TransportCostsOutput("transport_costs", model, {}).simulation_models() == ()
    assert SurveyReferencePopulationCoverageOutput("coverage", model, {}).simulation_models() == ()
    results = SimpleNamespace(model=model, replications=[0])
    metric = Metric(name="test", results=results, dependencies=[], query={}, compute=lambda: None)
    assert AssetOutput("asset", options={"asset": metric}).simulation_models() == (model,)
