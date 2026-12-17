from batch_test_support import batch_for_model

from batch_test_support import output_templates as outputs
import pytest
import polars as pl
from polars.testing import assert_frame_equal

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
    pop_trips_batch = batch_for_model(pop_trips, {"trips": outputs.trip_count(by_variable="mode"), "steps": outputs.plan_steps()})

    first = pop_trips_batch.compute()
    try:
        steps_run_1 = first["steps"].collect()
    finally:
        first["steps"].close()
    metrics_run_1 = first["trips"]

    # Remove the results then re run the model with the same inputs
    pop_trips.remove()

    pop_trips = PopulationGroupDayTrips(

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
    pop_trips_batch = batch_for_model(pop_trips, {"trips": outputs.trip_count(by_variable="mode"), "steps": outputs.plan_steps()})

    second = pop_trips_batch.compute()
    try:
        steps_run_2 = second["steps"].collect()
    finally:
        second["steps"].close()
    metrics_run_2 = second["trips"]

    # Raw tables are transient, so both calls execute the simulation.
    def represented_travel(steps):
        return (
            steps.group_by("mode")
            .agg(
                persons=pl.col("n_persons").sum(),
                distance=(pl.col("n_persons") * pl.col("distance")).sum(),
            )
            .sort("mode")
        )

    assert_frame_equal(represented_travel(steps_run_1), represented_travel(steps_run_2),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert_frame_equal(metrics_run_1.sort("mode"), metrics_run_2.sort("mode"),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
