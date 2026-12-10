from batch_test_support import batch_for_model

from batch_test_support import output_templates as outputs
import pytest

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
        "tests/back/integration/test_001_transport_zones_can_be_created.py::test_001_transport_zones_can_be_created",
        "tests/back/integration/test_003_car_costs_can_be_computed.py::test_003_car_costs_can_be_computed",
        "tests/back/integration/test_005_mobility_surveys_can_be_prepared.py::test_005_mobility_surveys_can_be_prepared",
    ],
    scope="session",
)
def test_008_group_day_trips_can_be_computed(test_data, gtfs_sources_folder):
    transport_zones = mobility.TransportZones(
        local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
        radius=test_data["transport_zones_radius"],
    )

    emp = EMPMobilitySurvey()

    pop = mobility.Population(
        transport_zones,
        sample_size=test_data["population_sample_size"],
    )

    car_mode = mobility.CarMode(transport_zones)
    walk_mode = mobility.WalkMode(transport_zones)
    bicycle_mode = mobility.BicycleMode(transport_zones)
    mode_registry = mobility.ModeRegistry([car_mode, walk_mode, bicycle_mode])
    public_transport_mode = mobility.PublicTransportMode(
        transport_zones,
        mode_registry=mode_registry,
        routing_parameters=mobility.PublicTransportRoutingParameters(
            gtfs_reference_date="2026-01-01",
            gtfs_sources_folder=gtfs_sources_folder,
            # These resources have no archive before the test's reference date.
            excluded_gtfs_sources=["transport_data_gouv:83830", "transport_data_gouv:84253", "transport_data_gouv:84341"],
            # Prefer the regional feed, then the other overlapping feeds.
            gtfs_feed_priority=[
                "transport_data_gouv:82321",
                "transport_data_gouv:82340",
                "transport_data_gouv:82348",
                "transport_data_gouv:83194",
                "transport_data_gouv:83582",
                "transport_data_gouv:83675",
            ],
        ),
    )

    group_day_trips = PopulationGroupDayTrips(

        population=pop,
        modes=[car_mode, walk_mode, bicycle_mode, public_transport_mode],
        activities=[HomeActivity(), WorkActivity(), OtherActivity(population=pop)],
        surveys=[emp],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(
                n_steps=1,
                n_steps_per_cost_update=0,
            ),
            destination_sequences=GroupDayTripsDestinationSequenceParameters(
                dest_prob_cutoff=0.9,
                cost_uncertainty_sd=1.0,
            ),
            mode_sequences=GroupDayTripsModeSequenceParameters(
                k_mode_sequences=6,
                mode_sequence_search_parallel=False,
            ),
        ),
    )
    group_day_trips_batch = batch_for_model(group_day_trips, {"plan_steps": outputs.plan_steps()})

    plan_steps = group_day_trips_batch.compute()["plan_steps"]
    try:
        assert plan_steps.collect().height > 0
    finally:
        plan_steps.close()
