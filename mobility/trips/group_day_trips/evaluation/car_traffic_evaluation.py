
import polars as pl
import geopandas as gpd

from shapely import linestrings
from .graph_lines import graph_lines

class CarTrafficEvaluation:
    
    def __init__(self, results):
        self.results = results
    
    
    def calculate(self, iteration: int | None = None) -> gpd.GeoDataFrame:
        """Calculate congestion geometry without writing an export."""
        if iteration is None:
            iteration = int(self.results.parameters.run.n_steps)

        iteration_transport_costs = self.results.run.iteration_transport_cost_assets[
            iteration - 1
        ]
        car_mode = [m for m in iteration_transport_costs.modes if m.inputs["parameters"].name == "car"]
        
        if len(car_mode) == 0:
            raise ValueError("No car mode in the model.")
            
        car_mode = car_mode[0]
        travel_costs = car_mode.inputs["travel_costs"]

        if hasattr(self.results, "road_flow_asset"):
            road_flow_asset = self.results.road_flow_asset
        else:
            road_flow_asset = iteration_transport_costs.congestion_flows._get()
        if road_flow_asset is None:
            congested_graph_asset = travel_costs.inputs["congested_path_graph"]
        else:
            congested_graph_asset = travel_costs.asset_for_road_flows(
                road_flow_asset
            ).inputs["congested_path_graph"]

        freeflow_graph = graph_lines(travel_costs.modified_path_graph)
        congested_graph = graph_lines(congested_graph_asset)
        
        comparison = (
            freeflow_graph
            .join(
                congested_graph.select(["edge_id", "point_id", "time"]),
                on=["edge_id", "point_id"],
                suffix="_congested"
            )
            .with_columns(
                time_ratio=pl.col("time_congested")/pl.col("time")
            )
            .with_columns(pl.len().over("edge_id").alias("n_points"))
            .filter(pl.col("n_points") == 2)
            .sort(["edge_id", "point_id"])
        )
        
        geoms = linestrings(
            comparison.select(["x", "y"]),
            indices=(comparison["edge_id"].rank("dense").cast(pl.Int64) - 1)
        )
        
        gdf = gpd.GeoDataFrame(
            comparison.filter(pl.col("point_id") == 0).select(["edge_id", "time", "time_congested", "time_ratio"]).to_pandas(),
            geometry=geoms,
            crs="EPSG:3035"
        )
        
        return gdf
