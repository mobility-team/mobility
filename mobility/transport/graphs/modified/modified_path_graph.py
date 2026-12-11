import os
import pathlib
import logging
import json

from importlib import resources
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.r_integration.r_script_runner import RScriptRunner
from mobility.transport.graphs.core.graph_cache_cleanup import graph_cache_paths
from mobility.transport.graphs.simplified.simplified_path_graph import SimplifiedPathGraph
from mobility.transport.graphs.modified.modifiers.speed_modifier import SpeedModifier
from mobility.transport.graphs.core.graph_gpkg_exporter import GraphGPKGExporter

from typing import List

class ModifiedPathGraph(FileAsset):

    def __init__(
            self,
            simplified_graph: SimplifiedPathGraph,
            speed_modifiers: List[SpeedModifier] = []
        ):
        
        inputs = {
            "mode_name": simplified_graph.mode_name,
            "simplified_graph": simplified_graph,
            "speed_modifiers": speed_modifiers
        }
        
        mode_name = simplified_graph.mode_name
        folder_path = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"])
        file_name = pathlib.Path("path_graph_" + mode_name) / "modified" / (mode_name + "-modified-path-graph")
        cache_path = folder_path / file_name

        super().__init__(inputs, cache_path)

    def get_cached_asset(self) -> pathlib.Path:
        
        logging.debug("Modified graph already prepared. Reusing the files in : " + str(self.cache_path.parent))
         
        return self.cache_path

    def _cache_paths_to_remove(self):
        return graph_cache_paths(self.cache_path, self.hash_path)

    def create_and_get_asset(self, enable_congestion: bool = False) -> pathlib.Path:
        
        logging.info("Modifying graph...")

        self.modify_graph(
            self.simplified_graph._get(),
            self.speed_modifiers
        )

        return self.cache_path

    def modify_graph(
            self,
            simplified_graph_path: pathlib.Path,
            speed_modifiers: List[SpeedModifier]
        ) -> None:
         
        script = RScriptRunner(resources.files('mobility.transport.graphs.modified').joinpath('modify_path_graph.R'))
        
        speed_modifiers = [sm._get() for sm in speed_modifiers]

        script.run(
            args=[
                str(simplified_graph_path),
                json.dumps(speed_modifiers),
                str(self.cache_path)
            ]
        )

        return None
    

    def convert_to_gpkg(self):
        gpkg_fp = GraphGPKGExporter().export(self)
        return gpkg_fp
    
