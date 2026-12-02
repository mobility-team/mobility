
from mobility.group_day_trips.outputs import parameters as _test_output_declaration
import pytest
import polars as pl

import mobility
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.trips.group_day_trips import (
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)
from mobility.surveys.france import EMPMobilitySurvey

@pytest.mark.dependency(
    depends=[
        "tests/back/integration/test_008_group_day_trips_can_be_computed.py::test_008_group_day_trips_can_be_computed"
    ],
    scope="session",
)
def test_010_group_day_trips_results_are_reproducible(test_data):
    transport_zones = mobility.TransportZones(
        local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
        radius=test_data["transport_zones_radius"],
    )
    emp = EMPMobilitySurvey()

    pop = mobility.Population(
        transport_zones,
        sample_size=test_data["population_sample_size"],
    )
    
    # Reuse the results from test 009
    pop_trips = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=pop,
        modes=[mobility.CarMode(transport_zones)],
        activities=[HomeActivity(), WorkActivity(), OtherActivity(population=pop)],
        surveys=[emp],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(
                n_steps=1,
                n_steps_per_cost_update=0,
                seed=0,
            ),
            destination_sequences=GroupDayTripsDestinationSequenceParameters(
                dest_prob_cutoff=0.9,
                cost_uncertainty_sd=1.0,
            ),
            mode_sequences=GroupDayTripsModeSequenceParameters(
                k_mode_sequences=3,
                mode_sequence_search_parallel=False,
            ),
        )
    )

    metrics_run_1 = pop_trips.run("weekday").results().metrics.aggregate()
    
    # Remove the results then re run the model with the same inputs
    pop_trips.remove()
    
    pop_trips = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=pop,
        modes=[mobility.CarMode(transport_zones)],
        activities=[HomeActivity(), WorkActivity(), OtherActivity(population=pop)],
        surveys=[emp],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(
                n_steps=1,
                n_steps_per_cost_update=0,
                seed=0,
            ),
            destination_sequences=GroupDayTripsDestinationSequenceParameters(
                dest_prob_cutoff=0.9,
                cost_uncertainty_sd=1.0,
            ),
            mode_sequences=GroupDayTripsModeSequenceParameters(
                k_mode_sequences=3,
                mode_sequence_search_parallel=False,
            ),
        )
    )

    metrics_run_2 = pop_trips.run("weekday").results().metrics.aggregate()
    
    # Compare results between runs
    comparison = (
        metrics_run_1 
        .join(metrics_run_2, on=["country", "variable"])
        .with_columns(
            delta=(pl.col("value_right") - pl.col("value")).abs()
        )
        .select("delta").sum().item()
    )
    
    assert comparison < 1e-9

