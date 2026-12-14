from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.input_hashing import hash_inputs
from mobility.runtime.parameter_values import ParameterValue
from mobility.transport.costs.parameters.generalized_cost_parameters import (
    GeneralizedCostParameters,
)
from mobility.transport.costs.path.path_generalized_cost import PathGeneralizedCost
from mobility.transport.modes.core.transport_mode import TransportMode
from mobility.transport.modes.public_transport import public_transport as pt_module
from mobility.transport.modes.public_transport import public_transport_graph as graph_module
from mobility.transport.modes.public_transport.gtfs_builder import GTFSBuilder


def test_public_transport_declaration_defers_graph_and_preserves_bound_identity(tmp_path, monkeypatch):
    import mobility
    from mobility.runtime.assets.planning import PreviewRequiresExecution, asset_planning_context
    from mobility.runtime.assets.resolver import asset_resolution_context
    from mobility.transport.modes.public_transport.gtfs.gtfs_router import GTFSRouter
    from mobility.transport.modes.public_transport.public_transport_travel_costs import (
        DeferredPublicTransportTravelCosts,
    )

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    feed = tmp_path / "feed.zip"
    feed.write_bytes(b"feed identity")
    zones = InMemoryAsset({"zones": "test"})
    leg_costs = InMemoryAsset({"leg": "walk"})
    leg_costs.active_routing_graph = InMemoryAsset({"graph": "walk"})
    leg_costs.active_routing_backend = "dodgr"
    leg_costs.active_cch_graph = None
    leg = TransportMode(
        name="walk", travel_costs=leg_costs,
        generalized_cost=PathGeneralizedCost(leg_costs, GeneralizedCostParameters(), "walk"),
        ghg_intensity=0.0,
    )
    parameters = pt_module.PublicTransportRoutingParameters(gtfs_source="files", gtfs_files=[feed])
    declaration = pt_module.PublicTransportMode(zones, first_leg_mode=leg, last_leg_mode=leg,
                                                routing_parameters=parameters)
    assert isinstance(declaration.travel_costs, DeferredPublicTransportTravelCosts)
    from mobility.runtime.project_cache import ProjectCache
    assert feed in ProjectCache().protected_paths()
    before = set(tmp_path.rglob("*"))
    with asset_planning_context():
        preview = declaration.for_iteration(1)
    assert preview.travel_costs is not declaration.travel_costs
    assert set(tmp_path.rglob("*")) == before
    audits = []
    def audit(router):
        audits.append(router.inputs_hash)
        return [feed]
    monkeypatch.setattr(GTFSRouter, "_audit_gtfs", audit)
    request = mobility.batch(audit=mobility.outputs.asset(mobility.GTFSAudit(declaration)))
    request.explain()
    assert audits == []
    assert request.compute()["audit"] == [feed]
    assert len(audits) == 1
    feed.write_bytes(b"changed feed identity")
    assert request.compute()["audit"] == [feed]
    assert len(audits) == 2 and audits[0] != audits[1]
    with asset_resolution_context():
        bound = declaration.bind_for_execution()
        direct = pt_module.PublicTransportMode(zones, first_leg_mode=leg, last_leg_mode=leg,
                                               routing_parameters=parameters)
        assert bound.travel_costs.inputs_hash == direct.travel_costs.inputs_hash
        assert bound.travel_costs.cache_path == direct.travel_costs.cache_path


def test_file_only_gtfs_does_not_discover_sources(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    feed = tmp_path / "feed.zip"
    feed.write_bytes(b"feed")
    zones = InMemoryAsset({"zones": "test"})
    discovery = Mock(side_effect=AssertionError("unexpected catalogue access"))
    monkeypatch.setattr(graph_module, "GTFSSources", discovery)
    parameters = graph_module.PublicTransportRoutingParameters(
        gtfs_source="files", gtfs_files=[feed]
    )
    graph = graph_module.PublicTransportGraph(zones, parameters)
    assert graph.gtfs_router.gtfs_sources is None
    assert graph.gtfs_router.inputs["gtfs_files"] == [feed]
    discovery.assert_not_called()


def test_public_transport_graph_defers_source_selection_until_execution(tmp_path, monkeypatch):
    import mobility
    from mobility.runtime.assets.resolver import asset_resolution_context
    from mobility.transport.modes.core.modal_transfer import WalkIntermodalTransfer
    from mobility.transport.modes.public_transport.public_transport_travel_costs import PublicTransportTravelCosts

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    zones = InMemoryAsset({"zones": "test"})
    zones.countries = ["fr"]
    parameters = graph_module.PublicTransportRoutingParameters(
        gtfs_source="auto", gtfs_reference_date="2026-09-01",
        gtfs_sources_folder=tmp_path,
    )
    discovery = Mock(return_value=None)
    monkeypatch.setattr(graph_module, "GTFSSources", discovery)
    graph = graph_module.PublicTransportGraph(zones, parameters)
    leg = InMemoryAsset({"leg": "walk"})
    leg.active_routing_graph = InMemoryAsset({"graph": "walk"})
    leg.active_routing_backend = "dodgr"
    leg.active_cch_graph = None
    arguments = dict(transport_zones=zones, parameters=parameters,
                     first_leg_travel_costs=leg, last_leg_travel_costs=leg,
                     first_leg_mode_name="walk", last_leg_mode_name="walk",
                     first_modal_transfer=WalkIntermodalTransfer(),
                     last_modal_transfer=WalkIntermodalTransfer())
    costs = PublicTransportTravelCosts(**arguments)
    request = mobility.batch(graph=mobility.outputs.asset(graph))
    before = set(tmp_path.rglob("*"))
    assert "must be resolved" in request.explain()["fallback_reason"]
    assert set(tmp_path.rglob("*")) == before
    discovery.assert_not_called()
    assert "must be resolved" in mobility.batch(costs=mobility.outputs.asset(costs)).explain()["fallback_reason"]
    with asset_resolution_context():
        bound = graph.bind_for_execution()
        direct = graph_module.PublicTransportGraph(zones, parameters)
        assert bound.inputs_hash == direct.inputs_hash
        assert bound.cache_path == direct.cache_path
        bound_costs = costs.bind_for_execution()
        direct_costs = PublicTransportTravelCosts(**arguments)
        assert bound_costs.inputs_hash == direct_costs.inputs_hash
        assert bound_costs.cache_path == direct_costs.cache_path


def test_old_gtfs_files_name_has_migration_message():
    with pytest.raises(ValueError, match="gtfs_files.*gtfs_source='both'"):
        graph_module.PublicTransportRoutingParameters(additional_gtfs_files=["feed.zip"])


@pytest.mark.parametrize("options", [
    {"gtfs_source": "files"},
    {"gtfs_source": "auto", "gtfs_files": ["feed.zip"]},
])
def test_gtfs_source_rejects_ambiguous_inputs(options):
    with pytest.raises(ValueError, match="gtfs_files"):
        graph_module.PublicTransportRoutingParameters(**options)


def test_cost_graph_tracks_the_selected_timetable_at_each_step(tmp_path):
    from mobility.runtime.assets.external_file import ExternalFile
    from mobility.runtime.assets.external_file import bound_sources
    from mobility.runtime.parameter_values import resolve_parameter_values
    from mobility.transport.costs.transport_costs import TransportCosts

    feed = tmp_path / "service.zip"
    feed.write_bytes(b"first")
    missing = tmp_path / "not-selected.zip"
    paths = ParameterValue.by_scenario_and_step(
        default=None, project={1: None, 2: [str(feed)]}, other=[str(missing)],
    )

    class Costs:
        for_iterations = TransportCosts.for_iterations

        def for_iteration(self, iteration, scenario):
            selected = resolve_parameter_values(paths, iteration=iteration, scenario=scenario)
            return InMemoryAsset({"sources": [ExternalFile(path).bind_for_execution()
                                              for path in selected or []]})

    assert bound_sources(Costs().for_iterations(("default",), range(1, 4))) == ()
    first = bound_sources(Costs().for_iterations(("project",), range(1, 4)))
    assert [source.path for source in first] == [feed]
    feed.write_bytes(b"changed contents")
    changed = bound_sources(Costs().for_iterations(("project",), range(1, 4)))
    assert changed[0].inputs_hash != first[0].inputs_hash
    # Final costs may use the timetable selected just after the last step.
    assert bound_sources(Costs().for_iterations(("project",), range(1, 3)))


@pytest.mark.parametrize("generated", [False, True])
@pytest.mark.usefixtures("internal_asset_execution")
def test_gtfs_files_are_selected_for_each_scenario_and_iteration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, generated: bool
) -> None:
    """Define a future service before selecting the iteration that introduces it."""
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    zones = InMemoryAsset({"zones": "Rennes"})
    zones.countries = ["fr"]

    # Source discovery is outside the scenario-resolution behavior tested here.
    monkeypatch.setattr(graph_module, "GTFSSources", Mock(wraps=graph_module.GTFSSources, return_value=None))
    walk_costs = InMemoryAsset({"parameters": {}})
    walk_costs.active_routing_graph = InMemoryAsset({"network": "walk"})
    walk_costs.active_routing_backend = "dodgr"
    walk_costs.active_cch_graph = None
    walk = TransportMode(
        name="walk",
        travel_costs=walk_costs,
        generalized_cost=InMemoryAsset({"parameters": GeneralizedCostParameters()}),
        ghg_intensity=0.0,
    )

    # The future file need not exist while the scenarios are being defined.
    extra_feed = tmp_path / "serm.zip"
    builder = GTFSBuilder("serm", "SERM", "r", "R", "train", "s")
    builder.add_stops({"a": [-1.68, 48.11], "b": [-1.67, 48.11]})
    builder.add_line([("a", "b", 60)], start_time=0, end_time=600, period=300)
    additional_source = builder.build_asset() if generated else str(extra_feed)
    mode = pt_module.PublicTransportMode(
        transport_zones=zones,
        first_leg_mode=walk,
        last_leg_mode=walk,
        routing_parameters=pt_module.PublicTransportRoutingParameters(
            gtfs_source="both",
            gtfs_reference_date="2026-07-24",
            gtfs_sources_folder=tmp_path / "sources",

            gtfs_files=ParameterValue.by_scenario_and_step(
                default=None, serm={1: [], 5: [additional_source]}
            ),
        ),
    )

    extra_feed.write_bytes(b"first timetable")
    graphs = {}
    for scenario, iteration in [("default", 5), ("serm", 1), ("serm", 4), ("serm", 5), ("serm", 6)]:
        resolved = mode.for_iteration(iteration, scenario=scenario)
        intermodal = resolved.travel_costs.intermodal_graph
        graph = intermodal.public_transport_graph
        # Old graphs must not be reused after changing their waiting window.
        old_inputs = {key: value for key, value in intermodal.inputs.items() if key != "version"}
        assert intermodal.inputs_hash != hash_inputs(old_inputs)
        old_cost_inputs = {**resolved.travel_costs.inputs, "version": "2"}
        assert resolved.travel_costs.inputs_hash != hash_inputs(old_cost_inputs)
        graphs[scenario, iteration] = graph
        settings = graph.inputs["parameters"]
        assert "gtfs_files" not in type(settings).model_fields
        assert "gtfs_reference_date" not in type(settings).model_fields
        assert resolved.travel_costs.inputs["parameters"] is settings
        assert resolved.travel_costs.intermodal_graph.inputs["parameters"] is settings
        assert settings.model_dump(mode="json")["wait_time_coeff"] == 2.0
        expected = [additional_source] if scenario == "serm" and iteration >= 5 else None
        sources = graph.gtfs_router.inputs["gtfs_files"]
        if generated and expected:
            # Parameter resolution may copy assets; their input identity is retained.
            assert [source.inputs_hash for source in sources] == [additional_source.inputs_hash]
        else:
            assert sources == expected
        assert bool(graph.gtfs_router.inputs["gtfs_file_sources"]) == (bool(expected) and not generated)

    assert graphs["default", 5].cache_path == graphs["serm", 4].cache_path
    assert graphs["serm", 5].cache_path == graphs["serm", 6].cache_path
    assert graphs["serm", 4].cache_path != graphs["serm", 5].cache_path

    from mobility.runtime.assets.external_file import bound_sources
    from mobility.transport.costs.transport_costs import TransportCosts
    cohort_costs = TransportCosts([mode]).for_iterations(("default", "serm"), range(1, 7))
    cohort_sources = bound_sources(cohort_costs)
    assert [source.path for source in cohort_sources] == ([] if generated else [extra_feed])

    if generated:
        # Generated feeds are identified by their asset inputs; requesting a
        # run identity must not require creating their archive first.
        # Recreating an unchanged service must reuse the graph.
        parameters = mode.routing_parameters
        parameters.gtfs_files = ParameterValue.by_scenario_and_step(
            default=None, serm={1: [], 5: [builder.build_asset()]}
        )
        repeated = mode.for_iteration(5, scenario="serm")
        repeated_graph = repeated.travel_costs.intermodal_graph.public_transport_graph
        assert repeated_graph.cache_path == graphs["serm", 5].cache_path
        assert not additional_source.cache_path.exists()

        builder.add_line([("a", "b", 60)], start_time=1200, end_time=1800, period=150)
        parameters.gtfs_files = ParameterValue.by_scenario_and_step(
            default=None, serm={1: [], 5: [builder.build_asset()]}
        )
    else:
        extra_feed.write_bytes(b"revised timetable")
        # A resolved mode may be reused across experiments. Its graph must
        # be rebuilt if a constant external feed changes at the same path.
        old_mode = mode.for_iteration(5, scenario="serm")
        old_graph = old_mode.travel_costs.intermodal_graph.public_transport_graph
        extra_feed.write_bytes(b"another timetable")
        new_mode = old_mode.for_iteration(5, scenario="serm")
        assert new_mode.travel_costs.intermodal_graph.public_transport_graph.inputs_hash != old_graph.inputs_hash

    # Only the scenario using the changed service gets a new graph hash.
    revised = mode.for_iteration(5, scenario="serm")
    revised_graph = revised.travel_costs.intermodal_graph.public_transport_graph
    assert revised_graph.cache_path != graphs["serm", 5].cache_path
    default = mode.for_iteration(5, scenario="default")
    default_graph = default.travel_costs.intermodal_graph.public_transport_graph
    assert default_graph.cache_path == graphs["default", 5].cache_path


def _fake_public_transport_travel_costs(**inputs):
    """Return a small PT travel-cost asset for constructor-only tests."""
    return InMemoryAsset(inputs)


def _fake_public_transport_generalized_cost(
    travel_costs,
    first_leg_mode_name,
    last_leg_mode_name,
    start_parameters,
    mid_parameters,
    last_parameters,
):
    """Return a small PT generalized-cost asset with resolved leg parameters."""
    return InMemoryAsset(
        {
            "travel_costs": travel_costs,
            "first_leg_mode_name": first_leg_mode_name,
            "last_leg_mode_name": last_leg_mode_name,
            "start_parameters": start_parameters,
            "mid_parameters": mid_parameters,
            "last_parameters": last_parameters,
        }
    )


def test_public_transport_for_iteration_resolves_walk_leg_parameters(monkeypatch):
    """Check that PT resolves scenario values owned by access and egress modes."""
    monkeypatch.setattr(
        pt_module,
        "PublicTransportTravelCosts",
        _fake_public_transport_travel_costs,
    )
    monkeypatch.setattr(
        pt_module,
        "PublicTransportGeneralizedCost",
        _fake_public_transport_generalized_cost,
    )

    walk_distance_cost = ParameterValue.by_scenario_and_step(
        {
            "default": {1: 0.0},
            "paid_walk": {1: 0.0, 2: 0.25},
        }
    )
    walk_parameters = GeneralizedCostParameters(
        cost_of_distance=walk_distance_cost,
    )
    walk_travel_costs = InMemoryAsset({"parameters": {}})
    walk_generalized_cost = PathGeneralizedCost(
        travel_costs=walk_travel_costs,
        parameters=walk_parameters,
        mode_name="walk",
    )
    walk_mode = TransportMode(
        name="walk",
        travel_costs=walk_travel_costs,
        generalized_cost=walk_generalized_cost,
        ghg_intensity=0.0,
    )

    public_transport = pt_module.PublicTransportMode(
        transport_zones="test-zones",
        first_leg_mode=walk_mode,
        last_leg_mode=walk_mode,
        routing_parameters=pt_module.PublicTransportRoutingParameters(
            gtfs_reference_date="2026-01-01",
            gtfs_sources_folder="inputs/gtfs_sources",
        ),
    )

    resolved_public_transport = public_transport.for_iteration(
        iteration=2,
        scenario="paid_walk",
    )
    resolved_generalized_cost = resolved_public_transport.inputs["generalized_cost"]

    assert (
        resolved_generalized_cost.inputs["start_parameters"].cost_of_distance
        == 0.25
    )
    assert (
        resolved_generalized_cost.inputs["last_parameters"].cost_of_distance
        == 0.25
    )
