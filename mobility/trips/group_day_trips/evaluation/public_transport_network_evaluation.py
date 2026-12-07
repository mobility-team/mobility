
import geopandas as gpd
import polars as pl
from shapely import linestrings

from .graph_lines import graph_lines


class PublicTransportNetworkEvaluation:
    """Build public-transport graph geometry for configured outputs."""

    def __init__(self, results):
        self.results = results

    def calculate(self) -> gpd.GeoDataFrame:
        """Calculate network geometry without writing an export."""
        modes = [mode for mode in self.results.modes if mode.inputs["parameters"].name == "walk/public_transport/walk"]
        if not modes:
            raise ValueError("No public transport mode in the model.")
        network = modes[0].inputs["travel_costs"].intermodal_graph.public_transport_graph
        graph = graph_lines(network, public_transport=True)
        return gpd.GeoDataFrame(
            graph.filter(pl.col("point_id") == 0).select(["edge_id", "time"]).to_pandas(),
            geometry=linestrings(graph.select(["x", "y"]), indices=graph["edge_id"]),
            crs="EPSG:3035",
        )
