import logging
import os
import pathlib
from importlib import resources
from typing import Any

import gtfs_kit
import geopandas as gpd
import numpy as np
import pandas as pd
import pyogrio
from shapely import linestrings

from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.external_file import declare_external_files, select_external_file
from mobility.runtime.assets.verified_file import VerifiedFile
from mobility.runtime.assets.planning import PreviewRequiresExecution, is_planning
from mobility.runtime.assets.resolver import get_current_asset_resolver
from mobility.runtime.parameter_values import ParameterValue, SensitivityValue
from mobility.spatial.transport_zones import TransportZones

from mobility.transport.modes.public_transport.gtfs.gtfs_sources import GTFSSources, GTFSSourceSelection

from .gtfs_data import GTFSData
from .gtfs_timetable import GTFSTimetable
from ..custom_gtfs import CustomGTFS


class GTFSRouter(FileAsset):
    """
    Prepare and save a Tuesday timetable for public-transport calculations.

    Original operating dates are preserved. The earliest Tuesday with the most
    stop visits is selected after spatial filtering and calendar exceptions.
    A batch request returns timetable table paths and the GeoPackage of stops and lines.
    Path calculations use the public-transport graph built from these tables.
    """

    def __init__(
        self,
        transport_zones: TransportZones,
        gtfs_sources: GTFSSources | None,
        gtfs_files: (
            ParameterValue | SensitivityValue
            | list[str | pathlib.Path | CustomGTFS]
            | str | pathlib.Path | CustomGTFS | None
        ) = None,
        expected_agencies: list[str] | None = None,
        gtfs_feed_priority: list[str] | None = None,
        gtfs_exclusions: dict[str, dict[str, list[str]]] | None = None,
        gtfs_max_calendar_distance_years: int | None = 1,
        service_start_date: str | None = None,
        service_end_date: str | None = None,
    ) -> None:
        """Reuse saved timetables only when sources and additional files are unchanged."""
        declarations = declare_external_files(gtfs_files)
        additional_sources = []
        source_selection = None
        gtfs_data = []
        sources_hash = None
        self._deferred_sources = gtfs_sources is not None and get_current_asset_resolver() is None
        if self._deferred_sources and is_planning():
            raise PreviewRequiresExecution("GTFS sources must be resolved to identify the timetable.")
        if gtfs_sources is not None and not self._deferred_sources:
            # Resolve the frozen inputs before naming any downstream cache files.
            sources_path = gtfs_sources._get()
            sources_hash = VerifiedFile.managed_snapshot(sources_path).identify(
                lambda: GTFSData.file_sha256(sources_path)
            )
            source_selection = GTFSSourceSelection(gtfs_sources, transport_zones, sources_hash)
            selected_sources = source_selection._get()
            gtfs_data = [
                GTFSData(
                    provider=source["provider"],
                    dataset_id=source["dataset_id"],
                    resource_id=source["resource_id"],
                    download_url=source["download_url"],
                    gtfs_file_date=source["gtfs_file_date"],
                    source_status=source["status"],
                    sources_created_at_utc=source["sources_created_at_utc"],
                    sha256=source["sha256"],
                )
                for source in selected_sources.to_dict("records")
            ]
        # A selected user file is an ordinary source node in the timetable graph.
        if gtfs_files is not None and not isinstance(
            gtfs_files, (ParameterValue, SensitivityValue)
        ):
            for path in self.normalize_gtfs_files(gtfs_files):
                # Generated feeds are already identified by their service inputs.
                if isinstance(path, CustomGTFS):
                    continue
                additional_sources.append(select_external_file(path, declarations))
        inputs = {
            "version": "15",
            "transport_zones": transport_zones,
            "gtfs_sources": gtfs_sources,
            "gtfs_sources_sha256": sources_hash,
            "gtfs_data": gtfs_data,
            "gtfs_files": gtfs_files,
            "expected_agencies": expected_agencies,
            "gtfs_feed_priority": gtfs_feed_priority or [],
            "gtfs_exclusions": {
                source: {kind: sorted(set(ids)) for kind, ids in sorted(scopes.items())}
                for source, scopes in sorted((gtfs_exclusions or {}).items())
            },
            "gtfs_max_calendar_distance_years": gtfs_max_calendar_distance_years,
            "service_start_date": service_start_date,
            "service_end_date": service_end_date,
            "gtfs_file_sources": additional_sources,
            "gtfs_source_selection": source_selection,
        }

        folder = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"])
        cache_path = {
            name: folder / f"gtfs_{name}.parquet"
            for name in ("agency", "routes", "stops", "trips", "stop_times", "transfers")
        }
        cache_path["stops_and_lines"] = folder / "gtfs_stops_and_lines.gpkg"

        super().__init__(inputs, cache_path)

    def bind_for_execution(self):
        """Resolve frozen GTFS sources before computing the timetable identity."""
        if not self._deferred_sources:
            return self
        if is_planning():
            raise PreviewRequiresExecution("GTFS sources must be resolved to identify the timetable.")
        if get_current_asset_resolver() is None:
            raise RuntimeError("GTFS sources can only be bound during batch execution.")
        return GTFSRouter(
            transport_zones=self.inputs["transport_zones"],
            gtfs_sources=self.inputs["gtfs_sources"],
            gtfs_files=self.inputs["gtfs_files"],
            expected_agencies=self.inputs["expected_agencies"],
            gtfs_feed_priority=self.inputs["gtfs_feed_priority"],
            service_start_date=self.inputs["service_start_date"],
            service_end_date=self.inputs["service_end_date"],
        )

    def _resolve(self, resolver, *args, **kwargs):
        bound = self.bind_for_execution()
        if bound is not self:
            return bound._get(*args, **kwargs)
        return super()._resolve(resolver, *args, **kwargs)

    def get_cached_asset(self) -> dict[str, pathlib.Path]:
        """Return the paths of all prepared timetable outputs."""
        return self.cache_path

    def create_and_get_asset(self) -> dict[str, pathlib.Path]:
        """Download the selected sources and cache the prepared timetable."""

        logging.info("Loading selected GTFS files from cache or their frozen URLs...")

        transport_zones = self.inputs["transport_zones"]
        gtfs_files = self.get_gtfs_files(transport_zones)

        supplied_files = self.inputs["gtfs_files"]
        if supplied_files is not None:
            # Keep assets in inputs for dependency resolution; resolve paths only here.
            gtfs_files.extend(
                str(source._get()) if isinstance(source, CustomGTFS) else source
                for source in self.normalize_gtfs_files(supplied_files)
            )

        self.prepare_gtfs_router(transport_zones, gtfs_files)

        return self.get_cached_asset()

    def prepare_gtfs_router(
        self,
        transport_zones: TransportZones,
        gtfs_files: list[str | pathlib.Path],
    ) -> None:
        """Save the selected timetable and a GeoPackage with stops, lines and preparation information."""
        source_assets = {str(asset.cache_path["zip"]): asset for asset in self.gtfs_data}
        source_ids = {path: f"{asset.provider}:{asset.resource_id}" for path, asset in source_assets.items()}
        tables, metadata = GTFSTimetable(
            gtfs_files,
            transport_zones._get(),
            resources.files("mobility.runtime.resources").joinpath("gtfs/gtfs_route_types.csv"),
            service_start_date=self.gtfs_sources.gtfs_service_start_date if self.gtfs_sources else self.inputs["service_start_date"],
            service_end_date=self.gtfs_sources.gtfs_service_end_date if self.gtfs_sources else self.inputs["service_end_date"],
            source_ids=source_ids,
            feed_priority=self.inputs["gtfs_feed_priority"],
            exclusions=self.inputs["gtfs_exclusions"],
            max_calendar_distance_years=self.inputs["gtfs_max_calendar_distance_years"],
        ).prepare()
        for source in metadata["sources"]:
            asset = source_assets.get(source["path"])
            if asset is not None:
                source.update(source_id=f"{asset.provider}:{asset.resource_id}",
                              download_url=asset.download_url, archive_date=asset.gtfs_file_date,
                              archive_sha256=asset.inputs.get("sha256"))
        metadata["gtfs_sources_sha256"] = self.gtfs_sources_sha256 or ""
        agencies = tables["agency"].agency_name.str.casefold()
        missing = [
            name
            for name in self.inputs["expected_agencies"] or []
            if not agencies.str.contains(name.casefold(), regex=False).any()
        ]
        if missing:
            raise ValueError(f"Expected agencies have no selected service: {missing}")

        # Write the GeoPackage last. Its absence marks interrupted preparation
        # as incomplete even when some Parquet tables have already been replaced.
        self.cache_path["stops_and_lines"].unlink(missing_ok=True)
        for name, table in tables.items():
            path = self.cache_path[name]
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix(".parquet.part")
            table.to_parquet(temporary, index=False)
            temporary.replace(path)
        metadata["version"] = self.inputs["version"]
        self.write_stops_and_lines(tables, metadata)

    def write_stops_and_lines(
        self, tables: dict[str, pd.DataFrame], metadata: dict[str, Any]
    ) -> None:
        """Save the selected day's map, source details and preparation assumptions.

        Lines connect consecutive retained stops with straight segments. They do
        not describe the actual road or track geometry supplied in shapes.txt.
        """
        # Count the full day's visits at each stop, including restricted visits.
        visits = tables["stop_times"].merge(
            tables["trips"][["trip_id", "route_id"]], on="trip_id"
        )
        counts = visits.groupby("stop_id").agg(
            stop_visits=("trip_id", "size"), line_count=("route_id", "nunique")
        )
        stops = tables["stops"].merge(counts, on="stop_id")
        stops["selected_date"] = metadata["selected_date"]
        stops = gpd.GeoDataFrame(
            stops, geometry=gpd.points_from_xy(stops.stop_lon, stops.stop_lat), crs=4326
        )

        # Keep separate directions and branches of each line without drawing
        # the same segment again for every departure.
        visits = visits.sort_values(["trip_id", "stop_sequence"])
        visits["from_stop_id"] = visits.groupby("trip_id").stop_id.shift()
        segments = visits.dropna(subset=["from_stop_id"]).rename(
            columns={"stop_id": "to_stop_id"}
        )
        segments = segments.loc[segments.from_stop_id.ne(segments.to_stop_id)]
        segments = segments.groupby(["route_id", "from_stop_id", "to_stop_id"], as_index=False).agg(
            trip_count=("trip_id", "nunique")
        )
        routes = tables["routes"].merge(
            tables["agency"][["agency_id", "agency_name"]], on="agency_id"
        )
        segments = segments.merge(routes, on="route_id")
        coordinates = stops.set_index("stop_id")[["stop_lon", "stop_lat"]]
        origins = coordinates.loc[segments.from_stop_id].to_numpy()
        destinations = coordinates.loc[segments.to_stop_id].to_numpy()
        geometry = linestrings(np.stack([origins, destinations], axis=1))
        segments["selected_date"] = metadata["selected_date"]
        lines = gpd.GeoDataFrame(segments, geometry=geometry, crs=4326)

        # Keep maps, source details and date selection together in one file.
        path = self.cache_path["stops_and_lines"]
        temporary = path.with_name(path.stem + ".part.gpkg")
        temporary.unlink(missing_ok=True)
        stops.to_file(temporary, layer="stops", driver="GPKG", index=False)
        lines.to_file(temporary, layer="lines", driver="GPKG", index=False)
        report_layers = ("sources", "tuesdays", "trip_overlaps", "within_feed_overlaps",
                         "headway_overlaps", "within_feed_headway_overlaps")
        for name in report_layers:
            report = pd.DataFrame(metadata[name])
            if name not in ("sources", "tuesdays") and report.empty:
                continue
            pyogrio.write_dataframe(report, temporary, layer=name, driver="GPKG")
        summary = {
            key: value for key, value in metadata.items() if key not in report_layers
        }
        pyogrio.write_dataframe(pd.DataFrame([summary]), temporary, layer="summary", driver="GPKG")
        temporary.replace(path)
        logging.info("Saved GTFS stops and lines to %s", path)

    @staticmethod
    def normalize_gtfs_files(
        gtfs_files: list[str | pathlib.Path | CustomGTFS] | str | pathlib.Path | CustomGTFS,
    ) -> list[str | CustomGTFS]:
        """Return paths and assets after checking scenario values are resolved."""
        if isinstance(gtfs_files, (ParameterValue, SensitivityValue)):
            raise ValueError(
                "gtfs_files still contains scenario or iteration values. "
                "Resolve the public transport mode with for_iteration(...) before "
                "preparing the timetable."
            )

        if isinstance(gtfs_files, (str, pathlib.Path, CustomGTFS)):
            gtfs_files = [gtfs_files]

        paths = []
        for path in gtfs_files:
            if not isinstance(path, (str, pathlib.Path, CustomGTFS)):
                raise ValueError(
                    "gtfs_files should contain only file paths or CustomGTFS assets. "
                    f"Got {type(path).__name__}: {path!r}."
                )
            paths.append(path if isinstance(path, CustomGTFS) else str(path))
        return paths

    def get_gtfs_files(self, transport_zones: TransportZones) -> list[str]:
        """Download usable source archives intersecting the transport zones."""
        return [str(source._get()["zip"]) for source in self.inputs["gtfs_data"]]

    def _audit_gtfs(self) -> list[pathlib.Path]:
        """
        Used to audit and verify GTFS files.
        For each GTFS in the defined Transport Zones, the function :
        - finds the date with the max number of services
        - if file shapes.txt is absent, recreates shapes based on stop sequences
        - computes number of trips on each shape for the max services date
        - identifies active stops on the max services date
        - exports stops and shapes enriched with trip count and route name as a GeoPackage file
        """
                
        transport_zones = self.inputs["transport_zones"]
        gtfs_files = self.get_gtfs_files(transport_zones)

        output_paths = []
        for i, gtfs_url in enumerate(gtfs_files, start=1):
            logging.info("GTFS")
            logging.info(gtfs_url)
            agencies = GTFSData.get_agencies_names(gtfs_url)

            try:
                feed = gtfs_kit.read_feed(gtfs_url, dist_units='m')
            except Exception as e:
                logging.info(f"Error in loading GTFS : {e}")

            # 1. Load the reference dataframes (make copies to avoid modifing the feed)
            # If shapes.txt et shape_id exist, load them :
            try:
                shapes_df = feed.shapes.copy()
                trips_df = feed.trips[['trip_id', 'route_id', 'shape_id']].copy()
            # Otherwise :
            except:
                shapes_df = None
                trips_df = feed.trips[['trip_id', 'route_id']].copy()

            routes_df = feed.routes[['route_id', 'route_short_name', 'route_long_name']].copy()
            stops_df = feed.stops[['stop_id','stop_name','stop_lat', 'stop_lon']].copy()
            stop_times_df = feed.stop_times.copy()

            dates = feed.get_dates()
            max_services_date = feed.compute_busiest_date(dates)
            logging.info(f"Max services date is {max_services_date}")

            # 2. Filter active trips for the busiest date
            #active_trips contains all the trips for the busiest date
            active_trips = feed.get_trips(date=max_services_date)
            if active_trips.empty:
                logging.info(f"No active trips found for {max_services_date}.")
            else :
                logging.info(f"{len(active_trips)} trips found for {max_services_date}")

                # 3. Get the active shapes corresponding to the target date, count the trips for each shape and add route name
                # 3A. If shapes_df is not null : group active trips by shape_id and count the number of trips for each shape_id
                if shapes_df is not None and not shapes_df.empty:
                    logging.info("File shapes.txt is present in GTFS feed, counting trips...")
                    
                    # Group active trips by shape_id and count the number of trips for each shape_id
                    trips_counts = active_trips.groupby(['shape_id']).size().reset_index(name='trip_count')
                    
                    # This part is added to manage the case where the same shapes may have different route_ids 
                    # even though they are on the same route
                    # Retrieve a unique route_id corresponding to each shape_id
                    shapes_routes = active_trips.groupby(['shape_id'])['route_id'].first().reset_index()
                    
                    # Add route_id to trips_counts
                    trips_counts = trips_counts.merge(
                        shapes_routes,
                        on='shape_id',
                        how='left'
                    )

                    # Remove trips with empty shape_id if they are still present
                    trips_counts = trips_counts[trips_counts['shape_id'].notna()]

                    # Create active_shapes_df
                    active_shapes_df = shapes_df[shapes_df['shape_id'].isin(active_trips['shape_id'])]

                # 3B. If shape_id doesn't exist : reconstruct the shapes
                else:
                    logging.info("File shapes.txt is missing in GTFS feed, reconstructing shapes...")
                    
                    # Join active_trips and stop_times_df to have the stop sequence for each trip 
                    trips_stop_sequences = pd.merge(
                        active_trips[['trip_id','route_id']],
                        stop_times_df[['trip_id','stop_id','stop_sequence']],
                        on='trip_id',
                        how='left'
                    )
                    
                    # Sort by trip_id and stop_sequence 
                    trips_stop_sequences = trips_stop_sequences.sort_values(by=['trip_id','stop_sequence'])

                    # Group by trip_id and concat stops_id in one unique string to rebuild a pseudo_shape_id
                    trips_with_pseudo_shape_id = trips_stop_sequences.groupby(['trip_id','route_id']).agg(
                        pseudo_shape_id=('stop_id', lambda x: '-'.join(x.astype(str)))
                    ).reset_index()

                    # Add the pseudo_shape_id to trips_with_stop_sequence
                    trips_stop_sequences = pd.merge(
                        trips_stop_sequences, 
                        trips_with_pseudo_shape_id[['trip_id','pseudo_shape_id']], 
                        on='trip_id'
                        )
                    
                    # Suppress all the non unique values to recreate a shapes df
                    pseudo_shapes = trips_stop_sequences[[
                        'pseudo_shape_id', 
                        'stop_id', 
                        'stop_sequence',
                        'route_id'
                    ]].drop_duplicates(subset=['pseudo_shape_id', 'stop_sequence'])

                    # Get the lat and long from stops_df and add stop_coords to pseudo_shapes
                    stops_coords = stops_df[['stop_id', 'stop_lat', 'stop_lon']].copy()
                    stops_coords = stops_coords.rename(columns={'stop_lat': 'shape_pt_lat','stop_lon': 'shape_pt_lon'})
                    pseudo_shapes = pd.merge(
                        pseudo_shapes, 
                        stops_coords, 
                        on='stop_id'
                    )
                    
                    # Finalize the structure (similar to shapes.txt)
                    # Rename stop_sequence into shape_pt_sequence
                    active_shapes_df = pseudo_shapes.rename(
                        columns={'stop_sequence': 'shape_pt_sequence',
                                'pseudo_shape_id': 'shape_id'}
                    )
                    # Sort by shape_id and shape_pt_sequence
                    active_shapes_df = active_shapes_df.sort_values(['shape_id', 'shape_pt_sequence'])
                    
                    # Group active trips by shape_id and count the number of trips for each pseudo_shape_id
                    logging.info("Counting trips...")
                    trips_counts = trips_with_pseudo_shape_id.groupby(['pseudo_shape_id']).size().reset_index(name='trip_count')
                    
                    # This part is added to manage the case where the same pseudo_shapes may have different route_ids 
                    # even though they are on the same route
                    # Retrieve a unique route_id corresponding to each shape_id
                    shapes_routes = trips_with_pseudo_shape_id.groupby(['pseudo_shape_id'])['route_id'].first().reset_index()

                    # Add route_id to trips_counts
                    trips_counts = trips_counts.merge(
                        shapes_routes,
                        on='pseudo_shape_id',
                        how='left'
                    )

                    trips_counts = trips_counts.rename(columns={'pseudo_shape_id': 'shape_id'})

                # Add route names to trips_counts
                trips_counts = trips_counts.merge(
                    routes_df,
                    on='route_id',
                    how='left'
                )

                # 4. Get the active stops corresponding to the target date
                # Keep only stop times for active trips
                active_stop_times = stop_times_df[stop_times_df['trip_id'].isin(active_trips['trip_id'])]

                # Extract the corresponding active stop_ids
                active_stop_ids = active_stop_times['stop_id'].unique()

                # Filter stops_df to only keep active stops
                active_stops_df = stops_df[stops_df['stop_id'].isin(active_stop_ids)]

                # 5. Enrich active_shapes_df and export gpkg
                # Creating GeoDataFrames for shapes and stops
                active_shapes_gdf = gtfs_kit.shapes.geometrize_shapes(active_shapes_df)
                active_stops_gdf = gtfs_kit.stops.geometrize_stops(active_stops_df)

                # Enrich shapes with trip_counts, route_id and route_names
                logging.info('Enriching shapes with trip counts and route names...')
                active_shapes_gdf = active_shapes_gdf.merge(
                    trips_counts, 
                    on='shape_id', 
                    how='left' 
                    )

                # Print some data about number of trips
                nb_shapes = active_shapes_gdf['shape_id'].nunique()
                trips_total = active_shapes_gdf['trip_count'].sum()
                logging.info(f"The network has {nb_shapes} different shapes with a total of {trips_total} trips on {max_services_date}")

                # Replace NaN values of trip_count by 0
                active_shapes_gdf['trip_count'] = active_shapes_gdf['trip_count'].fillna(0)
                #active_shapes_gdf = active_shapes_gdf[active_shapes_gdf['trip_count'] > 0.0]
                    
                # Export shapes and stops to gpkg
                output_path = pathlib.Path(os.environ["MOBILITY_PACKAGE_DATA_FOLDER"]) / "gtfs" / "gpkg" / f"gtfs_{i}.gpkg"
                output_path.parent.mkdir(parents=True, exist_ok=True)
                
                active_shapes_gdf.to_file(output_path,driver="GPKG",layer="shapes")
                active_stops_gdf.to_file(output_path,driver="GPKG",layer="stops")
                output_paths.append(output_path)

                # Print some info
                logging.info(f"GTFS stops and shapes exported as GeoPackage in file {output_path}")
        return output_paths
