import os
import pathlib
import logging
import json
import geopandas as gpd

from importlib import resources
from mobility.spatial.osm import OSMData
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.r_integration.r_script_runner import RScriptRunner
from mobility.transport.modes.core.osm_capacity_parameters import OSMCapacityParameters
from mobility.spatial.transport_zones import TransportZones
from mobility.transport.graphs.core.graph_cache_cleanup import graph_cache_paths
from mobility.transport.graphs.core.graph_gpkg_exporter import GraphGPKGExporter

class SimplifiedPathGraph(FileAsset):

    def __init__(
            self,
            mode_name: str,
            transport_zones: TransportZones,
            osm_capacity_parameters: OSMCapacityParameters
        ):
        
        available_modes = ["car", "bicycle", "walk"]
        if mode_name not in available_modes:
            raise ValueError(
                "Cannot compute travel costs for mode : '" + mode_name + "'. Available options are : " \
                + ", ".join(available_modes) + "."
            )

        osm_object_type = "w"
        osm_highway_tags = osm_capacity_parameters.get_highway_tags()

        if mode_name == "car":
            # dodgr's traffic-light logic needs more than just drivable road
            # ways. It also inspects signal and crossing objects, plus
            # highway=footway ways tagged as crossings. Keep those extra highway
            # values in the extract and include nodes so osmdata_sc preserves
            # the traffic-signal context before the car weighting profile drops
            # non-drivable ways.
            osm_object_type = "nw"
            osm_highway_tags = sorted(
                set(osm_highway_tags).union({"traffic_signals", "crossing", "footway"})
            )

        osm = OSMData(
            transport_zones.study_area,
            object_type=osm_object_type,
            key="highway",
            tags=osm_highway_tags,
            geofabrik_extract_date="260101",
            file_format="osm",
            boundary_buffer=10000.0
        )
        
        inputs = {
            "version": "4.9.2",
            "transport_zones": transport_zones,
            "osm": osm,
            "osm_capacity_parameters": osm_capacity_parameters,
            "mode_name": mode_name
        }
        
        file_name = pathlib.Path("path_graph_" + mode_name) / "simplified" / (mode_name + "-simplified-path-graph")
        cache_path = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"]) / file_name

        super().__init__(inputs, cache_path)

    def get_cached_asset(self) -> pathlib.Path:
        
        logging.debug("Path graph already prepared. Reusing the graph in : " + str(self.cache_path.parent))
        
        return self.cache_path

    def _cache_paths_to_remove(self):
        return graph_cache_paths(self.cache_path, self.hash_path)

    def create_and_get_asset(self) -> pathlib.Path:
        
        logging.info("Preparing travel costs for mode " + self.inputs["mode_name"])

        self.prepare_path_graph(
            self.inputs["transport_zones"],
            self.inputs["osm"]._get(),
            self.inputs["mode_name"],
            self.inputs["osm_capacity_parameters"],
            self.cache_path
        )

        return self.cache_path

    def prepare_path_graph(
            self,
            transport_zones: gpd.GeoDataFrame,
            osm_data_path: pathlib.Path,
            mode: str,
            osm_capacity_parameters: OSMCapacityParameters,
            output_file_path: pathlib.Path
        ) -> None:

    
        logging.info("Creating a routable graph, this might take a while...")
         
        script = RScriptRunner(resources.files('mobility.transport.graphs.simplified').joinpath('prepare_path_graph.R'))

        script.run(
            args=[
                str(transport_zones.cache_path),
                str(osm_data_path),
                mode,
                json.dumps(osm_capacity_parameters.model_dump(mode="json")),
                str(output_file_path)
            ]
        )

        return None


    def convert_to_gpkg(self):
        gpkg_fp = GraphGPKGExporter().export(self)
        return gpkg_fp
