from __future__ import annotations

import pandas as pd
import polars as pl
import geopandas as gpd
import numpy as np
import os

from typing import Annotated, List

from pydantic import Field
from mobility.activities.activity import Activity, ActivityParameters
from mobility.activities.leisure.leisure_facilities_distribution import LeisureFacilitiesDistribution
from mobility.runtime.parameter_values import ParameterValue, SensitivityValue
from mobility.runtime.validation_types import UnitIntervalFloat


class LeisureActivity(Activity):

    def __init__(
        self,
        value_of_time: float = None,
        saturation_fun_ref_level: float = None,
        saturation_fun_beta: float = None,
        destination_soft_capacity_factor: float = None,
        destination_shadow_price_sensitivity_coefficient: float = None,
        destination_shadow_price_min_coefficient: float = None,
        destination_sampling_overload_gamma: float = None,
        destination_sampling_min_attraction_factor: float = None,
        survey_ids: List[str] = None,
        radiation_lambda: float = None,
        opportunities: pd.DataFrame = None,
        country_value_coefficients: dict[str, float] | None = None,
        parameters: "LeisureParameters" | None = None
    ):
        
        parameters = self.prepare_parameters(
            parameters=parameters,
            parameters_cls=LeisureParameters,
            explicit_args={
                "value_of_time": value_of_time,
                "saturation_fun_ref_level": saturation_fun_ref_level,
                "saturation_fun_beta": saturation_fun_beta,
                "destination_soft_capacity_factor": destination_soft_capacity_factor,
                "destination_shadow_price_sensitivity_coefficient": (
                    destination_shadow_price_sensitivity_coefficient
                ),
                "destination_shadow_price_min_coefficient": (
                    destination_shadow_price_min_coefficient
                ),
                "destination_sampling_overload_gamma": destination_sampling_overload_gamma,
                "destination_sampling_min_attraction_factor": (
                    destination_sampling_min_attraction_factor
                ),
                "survey_ids": survey_ids,
                "radiation_lambda": radiation_lambda,
                "country_value_coefficients": country_value_coefficients,
            },
            owner_name="LeisureActivity",
        )

        super().__init__(
            name="leisure",
            opportunities=opportunities,
            parameters=parameters
        )

    
    def get_opportunities(self, transport_zones):

        if self.opportunities is not None:

            opportunities = self.opportunities

        else:

            transport_zones_asset = transport_zones
            transport_zones = transport_zones._get()
            
            opportunities = LeisureFacilitiesDistribution(
                study_area=transport_zones_asset.study_area,
            )._get()
            
            opportunities = gpd.sjoin(
                opportunities,
                transport_zones,
                how="left",  
                predicate="within"   
            ).drop(columns=["index_right"])
            opportunities = opportunities.dropna(subset=["transport_zone_id"])
            
            opportunities = (
                opportunities.groupby(["transport_zone_id", "local_admin_unit_id", "country", "weight"], dropna=False)["freq_score"]
                  .sum()
                  .reset_index()
            )
                        
            opportunities["n_opp"] = opportunities["weight"]*opportunities["freq_score"]

            opportunities = ( 
                opportunities[["transport_zone_id", "n_opp"]]
                .rename({"transport_zone_id": "to"}, axis=1)
            )
            opportunities["to"] = opportunities["to"].astype("Int32")
            
            if os.environ.get("MOBILITY_DEBUG") == "1":
                self.plot_opportunities_map(
                    transport_zones, 
                    opportunities, 
                    use_log = False
                    )
            
        opportunities = pl.from_pandas(opportunities)
        opportunities = self.enforce_opportunities_schema(opportunities)

        return opportunities
    
        
    def plot_opportunities_map(
            self,
            transport_zones: gpd.GeoDataFrame,
            opportunities: pd.DataFrame,
            zone_id_col: str = "transport_zone_id",
            opp_zone_col: str = "to",
            value_col: str = "n_opp",
            use_log: bool = False            
        ):
        
            if not isinstance(transport_zones, gpd.GeoDataFrame):
                tz = gpd.GeoDataFrame(transport_zones, geometry="geometry", crs="EPSG:4326")
            else:
                tz = transport_zones
        
            if pl is not None and isinstance(opportunities, pl.DataFrame):
                opp = opportunities.to_pandas()
            else:
                opp = opportunities.copy()
        
            m = tz.merge(
                opp.rename(columns={opp_zone_col: zone_id_col}),
                on=zone_id_col,
                how="left"
            )
        
            m[value_col] = m[value_col].fillna(0)
            m = m[m["geometry"].notna()]
            m = m[~m.geometry.is_empty]
        
            if not m.geometry.is_valid.all():
                m["geometry"] = m.buffer(0)
                m = m[m["geometry"].notna()]
                m = m[~m.geometry.is_empty]
        
            if use_log:
                log_col = f"log_{value_col}"
                m[log_col] = np.log1p(m[value_col])
                col_to_plot = log_col
            else:
                col_to_plot = value_col
        
            ax = m.plot(
                column=col_to_plot,
                legend=True,
                cmap="plasma",
                linewidth=0.1,
                edgecolor="white",
                aspect=1
            )
            ax.set_axis_off()
        
            return ax
        
            

class LeisureParameters(ActivityParameters):
    """Parameters specific to the leisure activity."""

    value_of_time: Annotated[float | ParameterValue | SensitivityValue, Field(default=10.0)]
    saturation_fun_ref_level: Annotated[float, Field(default=1.5, ge=0.0)]
    saturation_fun_beta: Annotated[float, Field(default=4.0, ge=0.0)]
    survey_ids: Annotated[
        list[str],
        Field(default_factory=lambda: ["7.71", "7.72", "7.73", "7.74", "7.75", "7.76", "7.77", "7.78"]),
    ]
    radiation_lambda: Annotated[UnitIntervalFloat, Field(default=0.99986)]
    country_value_coefficients: Annotated[
        dict[str, float],
        Field(default_factory=lambda: {"fr": 1.0, "ch": 1.0}),
    ]
