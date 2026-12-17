import os
import pathlib
import logging
import json
import pandas as pd
import geopandas as gpd
import numpy as np
from typing import Annotated, Literal

from importlib import resources
from pydantic import BaseModel, ConfigDict, Field, model_validator

from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.planning import PreviewRequiresExecution, is_planning
from mobility.runtime.assets.resolver import get_current_asset_resolver
from mobility.runtime.parameter_values import ParameterValue, SensitivityValue
from mobility.runtime.r_integration.r_script_runner import RScriptRunner
from mobility.spatial.transport_zones import TransportZones
from mobility.transport.graphs.core.graph_cache_cleanup import graph_cache_paths
from mobility.transport.modes.core.defaults import (
    DEFAULT_LONG_RANGE_MOTORIZED_MAX_BEELINE_DISTANCE_KM,
)
from .gtfs.gtfs_router import GTFSRouter
from .gtfs.gtfs_sources import GTFSSources
from .custom_gtfs import CustomGTFS
from mobility.transport.costs.path.path_travel_costs import PathTravelCosts
from mobility.transport.modes.core.transport_mode import TransportMode
from mobility.transport.modes.core.modal_transfer import IntermodalTransfer

class PublicTransportGraph(FileAsset):
    """
    A class for managing public transport travel costs calculations using GTFS files, inheriting from the FileAsset class.

    This class is responsible for creating, caching, and retrieving public transport travel costs 
    based on specified transport zones and travel modes, using a R script managed by the gtfs_graph method.
    
    Uses GTFS files that have been prepared by TransportZones, but a list of additional GTFS files
    (representing a project for instance) can be provided.
    
    Args:
        transport_zones (gpd.GeoDataFrame): GeoDataFrame containing transport zone geometries.
        parameters: PublicTransportRoutingParameters with an explicit GTFS reference date and sources folder.
    """

    def __init__(
            self,
            transport_zones: TransportZones,
            parameters: "PublicTransportRoutingParameters | None" = None
    ):
        if parameters is None:
            raise ValueError(
                "PublicTransportGraph requires PublicTransportRoutingParameters "
                "with an explicit `gtfs_reference_date` and `gtfs_sources_folder`."
            )

        self._deferred_sources = (
            parameters.gtfs_source != "files" and get_current_asset_resolver() is None
        )
        if self._deferred_sources:
            self._deferred_parameters = parameters
            settings = PublicTransportRoutingSettings(**{
                name: getattr(parameters, name)
                for name in PublicTransportRoutingSettings.model_fields
            })
            cache_path = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"]) / (
                "public_transport_graph/simplified/public-transport-graph"
            )
            super().__init__({"transport_zones": transport_zones, "parameters": settings}, cache_path)
            return
        
        gtfs_sources = None
        if parameters.gtfs_source != "files":
            gtfs_sources = GTFSSources(
                gtfs_reference_date=parameters.gtfs_reference_date,
                gtfs_sources_folder=parameters.gtfs_sources_folder,
                countries=self.get_countries(transport_zones),
                use_live_gtfs=parameters.use_live_gtfs,
                max_gtfs_file_age_days=parameters.max_gtfs_file_age_days,
                transport_zones=transport_zones,
                excluded_gtfs_sources=parameters.excluded_gtfs_sources,
                gtfs_service_start_date=parameters.gtfs_service_start_date,
                gtfs_service_end_date=parameters.gtfs_service_end_date,
            )

        gtfs_router = GTFSRouter(
            transport_zones=transport_zones,
            gtfs_sources=gtfs_sources,
            gtfs_files=parameters.gtfs_files,
            expected_agencies=parameters.expected_agencies,
            gtfs_feed_priority=parameters.gtfs_feed_priority,
            gtfs_exclusions=parameters.gtfs_exclusions,
            gtfs_max_calendar_distance_years=parameters.gtfs_max_calendar_distance_years,
            service_start_date=parameters.gtfs_service_start_date,
            service_end_date=parameters.gtfs_service_end_date,
        )

        # R needs routing settings; source assets stay in the router.
        settings = PublicTransportRoutingSettings(**{
            name: getattr(parameters, name)
            for name in PublicTransportRoutingSettings.model_fields
        })
        inputs = {
            "version": "5",
            "transport_zones": transport_zones,
            "gtfs_router": gtfs_router,
            "parameters": settings
        }

        file_name = "public_transport_graph/simplified/public-transport-graph"
        cache_path = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"]) / file_name

        super().__init__(inputs, cache_path)

    def bind_for_execution(self):
        if not self._deferred_sources:
            return self
        if is_planning():
            raise PreviewRequiresExecution("GTFS sources must be resolved to identify the public transport graph.")
        if get_current_asset_resolver() is None:
            raise RuntimeError("The public transport graph can only be bound during batch execution.")
        return PublicTransportGraph(self.inputs["transport_zones"], self._deferred_parameters)

    def _resolve(self, resolver, *args, **kwargs):
        bound = self.bind_for_execution()
        if bound is not self:
            return bound._get(*args, **kwargs)
        return super()._resolve(resolver, *args, **kwargs)

    def get_cached_asset(self) -> pd.DataFrame:
        logging.debug("Graph already prepared. Reusing the file : " + str(self.cache_path))
        return self.cache_path

    def _cache_paths_to_remove(self):
        return graph_cache_paths(self.cache_path, self.hash_path)

    def create_and_get_asset(self) -> pd.DataFrame:
        
        self.gtfs_graph(
            self.inputs["transport_zones"],
            self.inputs["gtfs_router"],
            self.inputs["parameters"]
        )

        return self.cache_path

    
    def gtfs_graph(
            self,
            transport_zones: TransportZones,
            gtfs_router: GTFSRouter,
            parameters: "PublicTransportRoutingSettings"
        ) -> pd.DataFrame:
        """
        Calculates travel costs for public transport between transport zones using the R script prepare_public_transport_graph.R

        Args:
            transport_zones (gpd.GeoDataFrame): GeoDataFrame containing transport zone geometries.
            gtfs_router : GTFSRouter object containing data about public transport routes and schedules.
            parameters: PublicTransportRoutingSettings

        """

        logging.info("Computing public transport travel costs...")
        timetable_paths = gtfs_router._get()
        
        script = RScriptRunner(resources.files('mobility.transport.modes.public_transport').joinpath('prepare_public_transport_graph.R'))
        
        script.run(
            args=[
                str(transport_zones.cache_path),
                json.dumps({name: str(path) for name, path in timetable_paths.items() if name != "stops_and_lines"}),
                json.dumps(parameters.model_dump(mode="json")),
                str(self.cache_path)
            ]
        )

        return None
    

    
    def get_countries(self, transport_zones: TransportZones) -> list[str]:
        """Return country codes from the actual transport zones."""
        countries = transport_zones.countries
        if not countries:
            raise ValueError("Transport zones should expose a country list.")
        return countries


class PublicTransportRoutingSettings(BaseModel):
    """
    Routing parameters for public transport.

    These parameters combine:
    - a coarse outer OD envelope through `max_beeline_distance`, in km
    - time-window and generalized-time constraints for the public transport leg

    `max_beeline_distance` is only used to prune obviously too-distant OD pairs
    before detailed multimodal routing. It does not replace the detailed public
    transport time constraints below.
    """

    model_config = ConfigDict(extra="forbid")

    start_time_min: Annotated[float, Field(default=6.5, ge=0.0, le=24.0)]
    start_time_max: Annotated[float, Field(default=8.0, ge=0.0, le=24.0)]
    max_traveltime: Annotated[float, Field(default=2.0, gt=0.0)]
    wait_time_coeff: Annotated[float, Field(default=2.0, gt=0.0)]
    transfer_time_coeff: Annotated[float, Field(default=2.0, gt=0.0)]
    no_show_perceived_prob: Annotated[float, Field(default=0.2, ge=0.0, le=1.0)]
    target_time: Annotated[float, Field(default=8.0, ge=0.0, le=24.0)]
    max_wait_time_at_destination: Annotated[
        float,
        Field(
            default=0.25,
            ge=0.0,
            description=(
                "Early-arrival allowance in hours used to filter stop arrivals "
                "before connecting them to destinations; 0.25 means 15 minutes."
            ),
        ),
    ]
    max_perceived_time: Annotated[float, Field(default=2.0, gt=0.0)]
    max_beeline_distance: Annotated[
        float,
        Field(default=DEFAULT_LONG_RANGE_MOTORIZED_MAX_BEELINE_DISTANCE_KM, gt=0.0),
    ]

    @model_validator(mode="after")
    def validate_time_window(self) -> "PublicTransportRoutingSettings":
        if self.start_time_max < self.start_time_min:
            raise ValueError("start_time_max should be greater than or equal to start_time_min.")
        return self


class PublicTransportRoutingParameters(PublicTransportRoutingSettings):
    """Public configuration combining timetable sources and routing settings."""

    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)

    gtfs_source: Literal["auto", "files", "both"] = "auto"
    gtfs_files: Annotated[
        ParameterValue | SensitivityValue
        | list[str | pathlib.Path | CustomGTFS]
        | str | pathlib.Path | CustomGTFS | None,
        Field(default=None),
    ]

    expected_agencies: Annotated[list[str] | None, Field(default=None)]
    gtfs_feed_priority: Annotated[
        list[str],
        Field(default_factory=list, description="Ordered overlapping feed IDs, highest priority first."),
    ]
    gtfs_exclusions: dict[str, dict[str, list[str]]] = Field(
        default_factory=dict,
        description="Original trip, service and route IDs to remove from each GTFS source.",
    )
    gtfs_max_calendar_distance_years: int | None = Field(
        default=1, ge=0,
        description="Maximum calendar date distance in years from the study window; None disables the limit.",
    )
    excluded_gtfs_sources: Annotated[
        list[str],
        Field(default_factory=list, description="Feeds deliberately omitted, as provider:resource_id."),
    ]
    gtfs_reference_date: Annotated[
        str | None,
        Field(
            default=None,
            description=(
                "Latest archive publication date to accept, in YYYY-MM-DD format."
            ),
        ),
    ]
    max_gtfs_file_age_days: Annotated[
        int | None,
        Field(
            default=None,
            ge=0,
            description=(
                "Maximum accepted age, in days, of an archived GTFS file "
                "relative to gtfs_reference_date. None disables this limit."
            ),
        ),
    ]
    gtfs_service_start_date: Annotated[
        str | None,
        Field(default=None, description="First service date to consider (YYYY-MM-DD). Set both service dates together."),
    ]
    gtfs_service_end_date: Annotated[
        str | None,
        Field(default=None, description="Last service date to consider, inclusive (YYYY-MM-DD)."),
    ]
    gtfs_sources_folder: Annotated[
        pathlib.Path | None,
        Field(
            default=None,
            description=(
                "Project folder where Mobility stores the GTFS sources SQLite file."
            ),
        ),
    ]
    use_live_gtfs: Annotated[
        bool,
        Field(
            default=False,
            description=(
                "Allow Mobility to use live GTFS URLs. This can make two runs "
                "select different public transport schedules."
            ),
        ),
    ]

    @model_validator(mode="before")
    @classmethod
    def reject_old_gtfs_files_name(cls, values):
        if isinstance(values, dict) and "additional_gtfs_files" in values:
            raise ValueError("`additional_gtfs_files` was removed; use `gtfs_files` and set `gtfs_source='both'` to keep including automatically selected feeds.")
        return values

    @model_validator(mode="after")
    def validate_sources(self) -> "PublicTransportRoutingParameters":
        for source, scopes in self.gtfs_exclusions.items():
            if not source or not scopes or set(scopes) - {"trips", "services", "routes"}:
                raise ValueError("gtfs_exclusions requires a source and trips, services or routes lists.")
            for ids in scopes.values():
                if not ids or any(not item for item in ids):
                    raise ValueError("gtfs_exclusions lists must contain nonempty IDs.")
            if source in self.excluded_gtfs_sources:
                raise ValueError(f"GTFS source {source!r} is also excluded entirely.")
        if len(self.gtfs_feed_priority) != len(set(self.gtfs_feed_priority)):
            raise ValueError("gtfs_feed_priority must not contain duplicate feed IDs.")
        if self.gtfs_files == []:
            self.gtfs_files = None
        if self.gtfs_source == "auto" and self.gtfs_files is not None:
            raise ValueError("Set gtfs_source='both' to combine automatic feeds and gtfs_files, or 'files' to use only gtfs_files.")
        if self.gtfs_source == "files" and self.gtfs_files is None:
            raise ValueError("gtfs_source='files' requires gtfs_files.")
        if self.gtfs_source == "files":
            if (self.gtfs_service_start_date is None) != (self.gtfs_service_end_date is None):
                raise ValueError("Provide both gtfs_service_start_date and gtfs_service_end_date.")
            if self.gtfs_service_start_date:
                GTFSSources.resolve_service_window(self.gtfs_service_start_date, self.gtfs_service_start_date, self.gtfs_service_end_date)
            return self
        if self.gtfs_reference_date is None:
            raise ValueError(
                "Public transport routing requires `gtfs_reference_date` "
                "(YYYY-MM-DD) to select reproducible GTFS inputs."
            )
        GTFSSources.parse_reference_date(self.gtfs_reference_date)
        GTFSSources.resolve_service_window(self.gtfs_reference_date, self.gtfs_service_start_date, self.gtfs_service_end_date)
        if self.gtfs_sources_folder is None:
            raise ValueError(
                "Public transport routing requires `gtfs_sources_folder`, for example "
                "`inputs/gtfs_sources`, so selected GTFS sources can be "
                "shared with other users."
            )
        return self
