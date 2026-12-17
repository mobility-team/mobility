from __future__ import annotations

from mobility.runtime.scenarios import Scenario

import os
import pathlib
import logging
import pandas as pd

from importlib import resources
from mobility.transport.graphs.core.path_graph import PathGraph
from mobility.transport.costs.travel_costs_asset import TravelCostsBase
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.cache_policy import CachePolicy
from mobility.runtime.assets.graph import asset_graph_key
from mobility.runtime.assets.planning import PreviewRequiresExecution, is_planning
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.resolver import (
    asset_resolution_context,
    get_current_asset_resolver,
)
from mobility.runtime.parameter_values import (
    bind_sensitivity_names,
    collect_sensitivity_values,
    resolve_parameter_values,
)
from mobility.runtime.r_integration.r_script_runner import RScriptRunner
from mobility.runtime.temporary import check_temporary_disk_limit, temporary_file_writer
from mobility.spatial.transport_zones import TransportZones
from mobility.transport.costs.parameters.path_routing_parameters import PathRoutingParameters
from mobility.transport.modes.core.osm_capacity_parameters import OSMCapacityParameters
from mobility.transport.graphs.modified.modifiers.speed_modifier import SpeedModifier
from mobility.transport.graphs.modified.modified_path_graph import ModifiedPathGraph
from mobility.transport.graphs.congested.congested_path_graph import CongestedPathGraph
from mobility.transport.graphs.cch.cch_path_graph import CCHPathGraph
from mobility.transport.graphs.contracted.contracted_path_graph import ContractedPathGraph
from mobility.transport.costs.od_flows_asset import VehicleODFlowsAsset

from typing import List


def _bind_mode_modifier_sensitivities(mode_name, modifiers):
    """Name modifier sensitivities without relying on list positions."""
    type_counts = {}
    for modifier in modifiers:
        type_counts[modifier.modifier_type] = type_counts.get(modifier.modifier_type, 0) + 1
    result = []
    for modifier in modifiers:
        unnamed = [item for item in collect_sensitivity_values(modifier.inputs["parameters"]) if item.name is None]
        if not unnamed:
            result.append(modifier)
            continue
        if type_counts[modifier.modifier_type] != 1:
            raise ValueError(
                f"Multiple {modifier.modifier_type!r} modifiers need explicit sensitivity names."
            )
        parameters = bind_sensitivity_names(
            modifier.inputs["parameters"], f"{mode_name}.modifiers.{modifier.modifier_type}",
        )
        inputs = {key: value for key, value in modifier.inputs.items()
                  if key not in {"parameters", "geometry_file_hashes"}}
        result.append(type(modifier)(**inputs, parameters=parameters))
    return result


class PathTravelCostsTable(TravelCostsBase, FileAsset):
    """Single path travel-cost table for one routing graph."""

    # The resolver can release its in-memory value when the last consumer is
    # finished. Existing file caches remain available to other executions.
    cache_policy = CachePolicy.REUSE_FILE_WRITE_TEMPORARY
    tracks_routing_cost_lifetime = True

    def __init__(
        self,
        *,
        mode_name: str,
        transport_zones: TransportZones,
        routing_graph,
        routing_parameters: PathRoutingParameters,
        cost_kind: str,
        backend: str,
        cch_graph: CCHPathGraph | None = None,
    ) -> None:
        self.mode_name = mode_name
        self.transport_zones = transport_zones
        self.routing_graph = routing_graph
        self.routing_parameters = routing_parameters
        self.cost_kind = cost_kind
        self.backend = backend
        self.cch_graph = cch_graph
        inputs = {
            "version": 1,
            "mode_name": mode_name,
            "transport_zones": transport_zones,
            "routing_graph": routing_graph,
            "routing_parameters": routing_parameters,
            "cost_kind": cost_kind,
            "backend": backend,
            "cch_graph": cch_graph,
        }
        cache_path = (
            pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"])
            / f"travel_costs_{cost_kind}_{mode_name}.parquet"
        )
        super().__init__(inputs, cache_path)

    def get_cached_asset(self) -> pd.DataFrame:
        """Return the cached OD travel-cost table."""
        resolver = get_current_asset_resolver()
        path = self.cache_path
        if resolver is not None:
            path = resolver.execution_cost_output_paths.get(asset_graph_key(self), path)
        logging.debug("Travel costs already prepared. Reusing the file : %s", str(path))
        return pd.read_parquet(path)

    def create_and_get_asset(self) -> pd.DataFrame:
        """Compute this OD travel-cost table from its routing graph."""
        logging.info("Preparing travel costs for mode %s", self.mode_name)
        self.transport_zones._get()
        return self._compute_costs_by_od()

    def _compute_costs_by_od(self) -> pd.DataFrame:
        """Compute path travel times and distances by OD."""
        logging.info("Computing travel times and distances by OD...")
        script = RScriptRunner(
            resources.files('mobility.transport.costs.path').joinpath(
                'prepare_travel_costs.R'
            )
        )
        resolver = get_current_asset_resolver()
        output_path = self.cache_path
        try:
            script.run(
                args=[
                    str(self.transport_zones.cache_path),
                    str(self.routing_graph._get()),
                    self.backend,
                    "" if self.cch_graph is None else str(self.cch_graph._get()),
                    str(self.routing_parameters.max_beeline_distance),
                    str(output_path),
                ]
            )
            if resolver is not None:
                # R controls this write, so check its size after it finishes.
                check_temporary_disk_limit()
            values = pd.read_parquet(output_path)
            return values
        except BaseException:
            if resolver is not None:
                output_path.unlink(missing_ok=True)
            raise

    @staticmethod
    def spill_execution_value(value: pd.DataFrame, path: pathlib.Path) -> None:
        """Spill a shared pandas cost table while preserving Parquet storage."""
        with temporary_file_writer(path) as file:
            value.to_parquet(file, index=False)

    @staticmethod
    def load_execution_value(path: pathlib.Path) -> pd.DataFrame:
        """Restore a shared path-cost table from its run-local spill."""
        return pd.read_parquet(path)


class PathTravelCosts(TravelCostsBase, InMemoryAsset):
    """
    Zone-to-zone path travel costs for car, walk and bicycle modes.

    The free-flow table uses a reused contracted CH graph. Congestion-bound
    tables use the current congested graph weights with a reusable CCH topology.
    Only the selected table is built when callers ask for costs.
    """

    # This selector creates its FileAsset table lazily, so the planner uses the
    # marker to give that table the selector's planned lifetime.
    tracks_routing_cost_lifetime = True

    def __init__(
            self,
            mode_name: str,
            transport_zones: TransportZones,
            routing_parameters: PathRoutingParameters,
            osm_capacity_parameters: OSMCapacityParameters,
            congestion: bool = False,
            congestion_flows_scaling_factor: float = 1.0,
            target_max_vehicles_per_od_endpoint: float = 1000.0,
            congestion_assignment_max_iterations: int = 10,
            congestion_assignment_max_gap: float = 0.05,
            congestion_assignment_retained_volume_share: float = 0.95,
            speed_modifiers: List[SpeedModifier] = [],
            modified_path_graph: ModifiedPathGraph | None = None,
            congested_path_graph: CongestedPathGraph | None = None,
            cch_path_graph: CCHPathGraph | None = None,
            contracted_path_graph: ContractedPathGraph | None = None,
            default_congestion: bool = False,
        ):
        """
        Initializes a TravelCosts object with the given transport zones and travel mode.

        Args:
            transport_zones (gpd.GeoDataFrame): GeoDataFrame defining the transport zones.
            mode (str): Mode of transportation for calculating travel costs.
        """
        routing_parameters = bind_sensitivity_names(routing_parameters, f"{mode_name}.routing")
        supplied_graphs = [modified_path_graph, congested_path_graph, cch_path_graph, contracted_path_graph]
        has_direct_graphs = any(graph is not None for graph in supplied_graphs)
        bound_modifiers = _bind_mode_modifier_sensitivities(mode_name, speed_modifiers)
        if has_direct_graphs and any(a is not b for a, b in zip(bound_modifiers, speed_modifiers)):
            raise ValueError("Explicit sensitivity names are required when supplying routing graphs directly.")
        speed_modifiers = bound_modifiers
        if has_direct_graphs and modified_path_graph is None:
            raise ValueError(
                "PathTravelCosts direct graph construction requires modified_path_graph. "
                "Pass contracted_path_graph for CH costs, and congested_path_graph plus "
                "cch_path_graph for CCH costs."
            )
        if has_direct_graphs and (congested_path_graph is None) != (cch_path_graph is None):
            raise ValueError(
                "PathTravelCosts direct graph construction requires both "
                "congested_path_graph and cch_path_graph for congestion costs."
            )
        if has_direct_graphs and default_congestion and (congested_path_graph is None or cch_path_graph is None):
            raise ValueError(
                "PathTravelCosts default_congestion=True requires congested_path_graph "
                "and cch_path_graph."
            )
        if has_direct_graphs and not default_congestion and contracted_path_graph is None:
            raise ValueError(
                "PathTravelCosts default_congestion=False requires contracted_path_graph."
            )

        if modified_path_graph is None:
            path_graph = PathGraph(
                mode_name,
                transport_zones,
                osm_capacity_parameters,
                congestion,
                congestion_flows_scaling_factor,
                target_max_vehicles_per_od_endpoint,
                congestion_assignment_max_iterations,
                congestion_assignment_max_gap,
                congestion_assignment_retained_volume_share,
                speed_modifiers
            )
            simplified_path_graph = path_graph.simplified
            modified_path_graph = path_graph.modified
            congested_path_graph = path_graph.congested
            cch_path_graph = path_graph.cch
            contracted_path_graph = path_graph.contracted
        else:
            path_graph = None
            simplified_path_graph = None

        self.mode_name = mode_name
        self.transport_zones = transport_zones
        self.simplified_path_graph = simplified_path_graph
        self.modified_path_graph = modified_path_graph
        self.congested_path_graph = congested_path_graph
        self.cch_path_graph = cch_path_graph
        self.contracted_path_graph = contracted_path_graph
        self._freeflow_costs = None
        self._congested_costs = None
        self.default_congestion = bool(default_congestion)
        
        inputs = {
            "transport_zones": transport_zones,
            "mode_name": mode_name,
            "simplified_path_graph": simplified_path_graph,
            "modified_path_graph": modified_path_graph,
            "congested_path_graph": congested_path_graph,
            "cch_path_graph": cch_path_graph,
            "contracted_path_graph": contracted_path_graph,
            "routing_parameters": routing_parameters,
            "osm_capacity_parameters": osm_capacity_parameters,
            "congestion": bool(congestion),
            "congestion_flows_scaling_factor": congestion_flows_scaling_factor,
            "speed_modifiers": list(speed_modifiers),
            "target_max_vehicles_per_od_endpoint": target_max_vehicles_per_od_endpoint,
            "congestion_assignment_max_iterations": congestion_assignment_max_iterations,
            "congestion_assignment_max_gap": congestion_assignment_max_gap,
            "congestion_assignment_retained_volume_share": congestion_assignment_retained_volume_share,
            "default_congestion": self.default_congestion,
        }
        super().__init__(inputs)

    def for_iteration(
        self,
        iteration: int,
        scenario: Scenario | str | None = None,
    ) -> "PathTravelCosts":
        """Return the path-cost variant selected for one iteration."""
        routing_parameters = self.inputs["routing_parameters"]
        resolved_routing_parameters = resolve_parameter_values(
            routing_parameters,
            scenario=scenario,
            iteration=iteration,
        )

        speed_modifiers = self.inputs["speed_modifiers"]
        resolved_speed_modifiers = [
            modifier.for_iteration(
                iteration,
                scenario=scenario,
            )
            for modifier in speed_modifiers
        ]

        if (
            resolved_routing_parameters == routing_parameters
            and resolved_speed_modifiers == speed_modifiers
        ):
            return self

        # Routing inputs define every graph below the simplified OSM graph.
        # Constructing a variant aligns every downstream asset hash with the
        # selected iteration. The files remain lazy and are only built on get().
        return PathTravelCosts(
            mode_name=self.inputs["mode_name"],
            transport_zones=self.inputs["transport_zones"],
            routing_parameters=resolved_routing_parameters,
            osm_capacity_parameters=self.inputs["osm_capacity_parameters"],
            congestion=self.inputs["congestion"],
            congestion_flows_scaling_factor=self.inputs[
                "congestion_flows_scaling_factor"
            ],
            target_max_vehicles_per_od_endpoint=self.inputs[
                "target_max_vehicles_per_od_endpoint"
            ],
            congestion_assignment_max_iterations=self.inputs[
                "congestion_assignment_max_iterations"
            ],
            congestion_assignment_max_gap=self.inputs[
                "congestion_assignment_max_gap"
            ],
            congestion_assignment_retained_volume_share=self.inputs[
                "congestion_assignment_retained_volume_share"
            ],
            speed_modifiers=resolved_speed_modifiers,
        )

    @property
    def freeflow_costs(self):
        """CH cost table, created only if static costs are requested."""
        if self._freeflow_costs is None:
            if self.contracted_path_graph is None:
                raise ValueError("CH routing requires contracted_path_graph.")
            self._freeflow_costs = PathTravelCostsTable(
                mode_name=self.mode_name,
                transport_zones=self.transport_zones,
                routing_graph=self.contracted_path_graph,
                routing_parameters=self.routing_parameters,
                cost_kind="free_flow",
                backend="ch",
            )
        return self._freeflow_costs

    @freeflow_costs.setter
    def freeflow_costs(self, value):
        self._freeflow_costs = value

    @property
    def congested_costs(self):
        """CCH cost table, created only if congestion-sensitive costs are requested."""
        if self._congested_costs is None:
            if self.congested_path_graph is None or self.cch_path_graph is None:
                raise ValueError("CCH routing requires congested_path_graph and cch_path_graph.")
            self._congested_costs = PathTravelCostsTable(
                mode_name=self.mode_name,
                transport_zones=self.transport_zones,
                routing_graph=self.congested_path_graph,
                routing_parameters=self.routing_parameters,
                cost_kind="congested",
                backend="cch",
                cch_graph=self.cch_path_graph,
            )
        return self._congested_costs

    @congested_costs.setter
    def congested_costs(self, value):
        self._congested_costs = value

    def planned_execution_cost_tables(self) -> list[PathTravelCostsTable]:
        """List lazy route tables so the run planner can count their consumers."""
        tables = []
        if self.contracted_path_graph is not None:
            tables.append(self.freeflow_costs)
        if self.congested_path_graph is not None and self.cch_path_graph is not None:
            tables.append(self.congested_costs)
        return tables


    def _resolve(self, resolver, congestion: bool = False, road_flow_asset: VehicleODFlowsAsset | None = None):
        """Select a path-cost table inside the active execution."""
        return self._select_cost_table(congestion, road_flow_asset)

    def _select_cost_table(self, congestion, road_flow_asset):
        if congestion and self._handles_congestion() is False:
            return self._get_cost_table(self.freeflow_costs)

        if congestion and road_flow_asset is not None:
            asset = self.asset_for_road_flows(road_flow_asset)
            if asset is not None:
                return self._get_cost_table(asset.congested_costs)

        # A congested cost table only differs from free-flow costs when it is
        # tied to an explicit road-flow asset.
        if self.default_congestion:
            return self._get_cost_table(self.congested_costs)
        return self._get_cost_table(self.freeflow_costs)

    def _get_cost_table(self, cost_table: PathTravelCostsTable) -> pd.DataFrame:
        """Resolve the selected table under its path selector's planned lifetime."""
        resolver = get_current_asset_resolver()
        if resolver is not None:
            resolver.inherit_execution_cost_uses(self, cost_table)
            return cost_table._get()

        with asset_resolution_context() as resolver:
            resolver.inherit_execution_cost_uses(self, cost_table)
            return cost_table._get()
    
    def get_congested_graph_path(self, flow_asset=None) -> pathlib.Path:
        """Return the graph path backing the current congested cost view."""
        graph = (self.asset_for_flow_asset(flow_asset).congested_path_graph
                 if flow_asset is not None else self.congested_path_graph)
        resolver = get_current_asset_resolver()
        if resolver is not None:
            path = resolver.congested_graph_paths.get(asset_graph_key(graph))
            if path is not None:
                return path
        return graph._get()

    def asset_for_road_flows(self, road_flow_asset: VehicleODFlowsAsset | None):
        if road_flow_asset is None:
            return None
        if self._handles_congestion() is False:
            return None
        return self.asset_for_flow_asset(road_flow_asset)

    def _handles_congestion(self) -> bool:
        """Return whether this path mode can use congestion-sensitive costs."""
        if hasattr(self, "congested_path_graph"):
            congested_path_graph = self.congested_path_graph
        else:
            congested_path_graph = self.inputs["congested_path_graph"]
        if congested_path_graph is None:
            return False
        return bool(congested_path_graph.inputs["handles_congestion"])

    def asset_for_flow_asset(self, flow_asset):
        congested_graph = CongestedPathGraph(
            modified_graph=self.inputs["modified_path_graph"],
            cch_graph=self.inputs["cch_path_graph"],
            transport_zones=self.inputs["transport_zones"],
            handles_congestion=self.inputs["congested_path_graph"].inputs["handles_congestion"],
            congestion_flows_scaling_factor=self.inputs["congested_path_graph"].inputs["congestion_flows_scaling_factor"],
            target_max_vehicles_per_od_endpoint=self.inputs["congested_path_graph"].inputs["target_max_vehicles_per_od_endpoint"],
            congestion_assignment_max_iterations=self.inputs["congested_path_graph"].inputs["congestion_assignment_max_iterations"],
            congestion_assignment_max_gap=self.inputs["congested_path_graph"].inputs["congestion_assignment_max_gap"],
            congestion_assignment_retained_volume_share=self.inputs["congested_path_graph"].inputs["congestion_assignment_retained_volume_share"],
            vehicle_flows=flow_asset,
        )

        variant = PathTravelCosts(
            mode_name=self.inputs["mode_name"],
            transport_zones=self.inputs["transport_zones"],
            routing_parameters=self.inputs["routing_parameters"],
            osm_capacity_parameters=self.inputs["osm_capacity_parameters"],
            target_max_vehicles_per_od_endpoint=self.inputs["target_max_vehicles_per_od_endpoint"],
            congestion_assignment_max_iterations=self.inputs["congestion_assignment_max_iterations"],
            congestion_assignment_max_gap=self.inputs["congestion_assignment_max_gap"],
            congestion_assignment_retained_volume_share=self.inputs["congestion_assignment_retained_volume_share"],
            modified_path_graph=self.inputs["modified_path_graph"],
            congested_path_graph=congested_graph,
            cch_path_graph=self.inputs["cch_path_graph"],
            contracted_path_graph=self.inputs["contracted_path_graph"],
            default_congestion=True,
        )
        return variant

    @property
    def active_routing_backend(self) -> str:
        """Backend used by this cost asset's current default table."""
        return "cch" if self.default_congestion else "ch"

    @property
    def active_routing_graph(self):
        """Graph used by this cost asset's current default table."""
        return self.congested_path_graph if self.default_congestion else self.contracted_path_graph

    @property
    def active_cch_graph(self):
        """CCH topology used by this cost asset's current default table, if any."""
        return self.cch_path_graph if self.default_congestion else None

    def remove(self) -> None:
        """Remove path travel-cost tables owned by this selector."""
        if getattr(self, "_freeflow_costs", None) is not None or getattr(self, "contracted_path_graph", None) is not None:
            self.freeflow_costs.remove()
        if (
            getattr(self, "_congested_costs", None) is not None
            or (
                getattr(self, "congested_path_graph", None) is not None
                and getattr(self, "cch_path_graph", None) is not None
            )
        ):
            self.congested_costs.remove()

    def remove_congestion_artifacts(self, road_flow_asset: VehicleODFlowsAsset) -> None:
        """Remove one congestion-specific travel-cost variant and owned graph caches."""
        variant = self.asset_for_road_flows(road_flow_asset)
        if variant is None or variant is self:
            return

        variant.congested_costs.remove()

        congested_graph = variant.congested_path_graph
        if congested_graph is not None:
            congested_graph.remove()
