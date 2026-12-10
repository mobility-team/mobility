import pandas as pd

from mobility.runtime.parameter_values import ParameterValue
from mobility.runtime.scenarios import Scenario
from mobility.transport.costs.generalized_cost import GeneralizedCost
from mobility.transport.costs.parameters.generalized_cost_parameters import GeneralizedCostParameters
from mobility.transport.costs.transport_costs import TransportCosts
from mobility.transport.modes.core.transport_mode import TransportMode


class SimpleGeneralizedCost(GeneralizedCost):
    """One fixed OD pair whose cost depends on the configured coefficient."""

    def _from_resolved_inputs(self, inputs):
        return SimpleGeneralizedCost(inputs)

    def get(self, metrics, **kwargs):
        parameters = self.inputs["parameters"]
        return pd.DataFrame({
            "from": [1], "to": [2], "mode": ["walk"],
            "cost": [parameters.cost_constant], "distance": [10.0], "time": [1.0],
            "walk_distance": [10.0],
        })


def test_free_flow_cost_comparison_uses_scenarios_without_a_simulation():
    parameters = GeneralizedCostParameters(
        cost_constant=ParameterValue.by_scenario(default=1.0, project=3.0),
    )
    cost = SimpleGeneralizedCost({"parameters": parameters, "travel_costs": None})
    mode = TransportMode(name="walk", travel_costs=None, generalized_cost=cost, ghg_intensity=0)

    result = TransportCosts([mode]).scenario_costs(
        [Scenario(name="default"), Scenario(name="project")], iteration=1,
    ).sort("scenario")

    assert result.select("scenario", "sensitivity_case", "from", "to", "cost").rows() == [
        ("default", "base", 1, 2, 1.0),
        ("project", "base", 1, 2, 3.0),
    ]


def test_free_flow_cost_comparison_includes_sensitivity_cases():
    from mobility.runtime.parameter_values import SensitivityValue

    parameters = GeneralizedCostParameters(
        cost_constant=SensitivityValue.values(1.0, [4.0], name="walk_cost"),
    )
    cost = SimpleGeneralizedCost({"parameters": parameters, "travel_costs": None})
    mode = TransportMode(name="walk", travel_costs=None, generalized_cost=cost, ghg_intensity=0)

    result = TransportCosts([mode]).scenario_costs([Scenario(name="default")], iteration=1)
    assert result.select("scenario", "sensitivity_case", "cost").rows() == [
        ("default", "base", 1.0),
        ("default", "walk_cost_1", 4.0),
    ]


def test_batch_previews_and_computes_derived_free_flow_costs():
    from types import SimpleNamespace
    import mobility

    parameters = GeneralizedCostParameters(
        cost_constant=ParameterValue.by_scenario(default=1.0, project=3.0),
    )
    cost = SimpleGeneralizedCost({"parameters": parameters, "travel_costs": None})
    mode = TransportMode(name="walk", travel_costs=None, generalized_cost=cost, ghg_intensity=0)
    model = SimpleNamespace(
        modes=[mode], scenarios=["default", "project"],
        expanded_scenarios=(Scenario(name="default")._for_case(None, 0),
                            Scenario(name="project")._for_case(None, 1)),
        _validate_model_scope=lambda: None,
    )
    source = mobility.outputs.transport_costs(model, scenario="project", steps=1)
    batch = mobility.batch(costs=source, doubled=mobility.outputs.derived(source, lambda frame: frame["cost"] * 2))
    preview = batch.explain()
    assert preview["outputs"]["costs"]["type"] == "transport_costs"
    assert preview["outputs"]["doubled"]["source"] == "costs"
    result = batch.compute()
    assert result["costs"]["cost"].to_list() == [3.0]
    assert result["doubled"].to_list() == [6.0]


def test_pinned_transport_cost_survives_simulation_consumer_cleanup():
    from mobility.runtime.assets.graph import asset_graph_key
    from mobility.runtime.assets.resolver import AssetResolver, asset_resolution_context

    parameters = GeneralizedCostParameters(cost_constant=1.0)
    cost = SimpleGeneralizedCost({"parameters": parameters, "travel_costs": None})
    mode = TransportMode(name="walk", travel_costs=None, generalized_cost=cost, ghg_intensity=0)
    first = TransportCosts([mode]).for_iteration(1)
    equivalent = TransportCosts([mode]).for_iteration(1)
    resolver = AssetResolver()
    with asset_resolution_context(resolver), resolver.pin_in_memory_assets([first]):
        value = first.get()
        resolver._discard_execution_cost_asset(asset_graph_key(equivalent))
        assert equivalent.get() is value
    resolver.close()


def test_batch_reduces_derived_output_before_unrelated_costs(monkeypatch):
    from types import SimpleNamespace
    import mobility

    parameters = GeneralizedCostParameters(
        cost_constant=ParameterValue.by_scenario(default=1.0, project=3.0),
    )
    cost = SimpleGeneralizedCost({"parameters": parameters, "travel_costs": None})
    mode = TransportMode(name="walk", travel_costs=None, generalized_cost=cost, ghg_intensity=0)
    model = SimpleNamespace(
        modes=[mode], scenarios=["default", "project"],
        expanded_scenarios=(Scenario(name="default")._for_case(None, 0),
                            Scenario(name="project")._for_case(None, 1)),
        _validate_model_scope=lambda: None,
    )
    order = []
    original_get = SimpleGeneralizedCost.get

    def record_get(asset, *args, **kwargs):
        order.append(asset.inputs["parameters"].cost_constant)
        return original_get(asset, *args, **kwargs)

    def reduce(frame):
        order.append("reduce")
        return frame["cost"].sum()

    monkeypatch.setattr(SimpleGeneralizedCost, "get", record_get)
    source = mobility.outputs.transport_costs(model, scenario="default")
    other = mobility.outputs.transport_costs(model, scenario="project")
    result = mobility.batch(total=mobility.outputs.derived(source, reduce), other=other).compute()
    assert result["total"] == 1.0
    assert order == [1.0, "reduce", 3.0]


def test_batch_reuses_equivalent_costs_across_models_and_hidden_dependencies(monkeypatch):
    from types import SimpleNamespace
    import mobility

    parameters = GeneralizedCostParameters(cost_constant=1.0)
    cost = SimpleGeneralizedCost({"parameters": parameters, "travel_costs": None})
    mode = TransportMode(name="walk", travel_costs=None, generalized_cost=cost, ghg_intensity=0)
    variant = Scenario(name="default")._for_case(None, 0)

    def model():
        return SimpleNamespace(modes=[mode], scenarios=["default"], expanded_scenarios=(variant,),
                               _validate_model_scope=lambda: None)

    builds = []
    original = TransportCosts.create_and_get_asset

    def build(asset):
        builds.append(asset.inputs_hash)
        return original(asset)

    monkeypatch.setattr(TransportCosts, "create_and_get_asset", build)
    first = mobility.outputs.transport_costs(model(), scenario="default")
    second = mobility.outputs.transport_costs(model(), scenario="default")
    result = mobility.batch(total=mobility.outputs.derived(first, lambda frame: frame["cost"].sum()),
                            costs=second).compute()
    assert result["total"] == 1.0
    assert result["costs"]["cost"].to_list() == [1.0]
    assert len(builds) == 1


def test_batch_combines_independent_asset_with_derived_output():
    import mobility
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    builds = []

    class CountedAsset(InMemoryAsset):
        def create_and_get_asset(self):
            builds.append(True)
            return 7

    value = CountedAsset({"name": "independent"})
    source = mobility.outputs.asset(value)
    batch = mobility.batch(answer=mobility.outputs.derived(source, lambda number: number * 6),
                           original=mobility.outputs.asset(value))
    assert batch.explain()["outputs"]["original"]["cache"] == "execution-scoped"
    assert builds == []
    assert batch.compute() == {"answer": 42, "original": 7}
    assert len(builds) == 1


def test_batch_keeps_transport_costs_for_a_later_asset(monkeypatch):
    from types import SimpleNamespace
    import mobility
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    parameters = GeneralizedCostParameters(cost_constant=1.0)
    cost = SimpleGeneralizedCost({"parameters": parameters, "travel_costs": None})
    mode = TransportMode(name="walk", travel_costs=None, generalized_cost=cost, ghg_intensity=0)
    variant = Scenario(name="default")._for_case(None, 0)
    model = SimpleNamespace(modes=[mode], scenarios=["default"], expanded_scenarios=(variant,),
                            _validate_model_scope=lambda: None)
    shared = TransportCosts([mode]).for_iteration(1, scenario=variant)
    builds = []
    original = TransportCosts.create_and_get_asset

    def build(asset):
        builds.append(asset.inputs_hash)
        return original(asset)

    class CostConsumer(InMemoryAsset):
        def create_and_get_asset(self):
            return self.inputs["costs"].get()["cost"].sum()

    monkeypatch.setattr(TransportCosts, "create_and_get_asset", build)
    output = mobility.outputs.transport_costs(model, scenario="default")
    consumer = mobility.outputs.asset(CostConsumer({"costs": shared}))
    result = mobility.batch(costs=output, total=consumer).compute()
    assert result["total"] == 1.0
    assert len(builds) == 1
