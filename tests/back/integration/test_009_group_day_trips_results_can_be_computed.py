from batch_test_support import batch_for_model

from batch_test_support import output_templates as outputs
import pytest

import mobility
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.trips.group_day_trips import (
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsOutputParameters,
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
def test_009_group_day_trips_results_can_be_computed(test_data):
    transport_zones = mobility.TransportZones(
        local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
        radius=test_data["transport_zones_radius"],
    )
    emp = EMPMobilitySurvey()

    pop = mobility.Population(
        transport_zones,
        sample_size=test_data["population_sample_size"],
    )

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
            outputs=GroupDayTripsOutputParameters(
                cache_step_events=True,
            ),
            destination_sequences=GroupDayTripsDestinationSequenceParameters(
                dest_prob_cutoff=0.9,
                cost_uncertainty_sd=1.0,
            ),
            mode_sequences=GroupDayTripsModeSequenceParameters(
                k_mode_sequences=3,
                mode_sequence_search_parallel=False,
            ),
        ),
    )
    pop_trips_batch = batch_for_model(pop_trips, {
            "trips": outputs.trip_count(by_variable="mode"),
            "trips_by_activity": outputs.trip_count(by_variable="activity"),
            "trips_by_time": outputs.trip_count(by_variable="time_bin"),
            "trips_by_distance": outputs.trip_count(by_variable="distance_bin"),
            "distance": outputs.travel_distance(by_variable="mode"),
            "distance_per_person": outputs.travel_distance(normalize_by="person_count", normalize_scope="study_area"),
            "time_per_person": outputs.travel_time(normalize_by="person_count", normalize_scope="study_area"),
            "cost_per_person": outputs.cost(normalize_by="person_count", normalize_scope="study_area"),
            "ghg_per_person": outputs.ghg_emissions(normalize_by="person_count", normalize_scope="study_area"),
            "immobility": outputs.immobility(),
            "occupation": outputs.opportunity_occupation(),
            "trips_by_group": outputs.trip_count_by_demand_group(),
            "trips_plot": outputs.trip_count(by_variable="mode", output="plot"),
            "step_metrics": outputs.step_metrics(),
            "transitions": outputs.transitions(),
        })

    results = pop_trips_batch.compute()
    try:
        for name in (
            "trips", "trips_by_activity", "trips_by_time", "trips_by_distance",
            "distance", "distance_per_person", "time_per_person", "cost_per_person",
            "ghg_per_person", "immobility", "occupation", "trips_by_group",
        ):
            assert results[name].height > 0, name
        assert {"mode", "trip_count"}.issubset(results["trips"].columns)
        assert len(results["trips_plot"].data) > 0
        diagnostics = results["step_metrics"].collect()
        assert {"step", "total_loss", "observed_entropy", "mean_utility"}.issubset(diagnostics.columns)
        assert results["transitions"].collect().height > 0
    finally:
        results["step_metrics"].close()
        results["transitions"].close()
