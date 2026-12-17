
from mobility.group_day_trips.outputs import parameters as _test_output_declaration
import pytest
import polars as pl

import mobility
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.trips.group_day_trips import (
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsOutputParameters,
    GroupDayTripsParameters,
    GroupDayTripsPeriodParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)
from mobility.surveys.france import EMPMobilitySurvey


@pytest.mark.dependency(
    depends=[
        "tests/back/integration/test_008_group_day_trips_can_be_computed.py::test_008_group_day_trips_can_be_computed",
    ],
    scope="session",
)
def test_008c_group_day_trips_parameter_values_change_iteration_2(test_data, gtfs_sources_folder):
    transport_zones = mobility.TransportZones(
        local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
        radius=test_data["transport_zones_radius"],
    )

    emp = EMPMobilitySurvey()
    pop = mobility.Population(
        transport_zones,
        sample_size=test_data["population_sample_size"],
    )

    def build_modes():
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
        return [car_mode, walk_mode, bicycle_mode, public_transport_mode]

    static = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=pop,
        modes=build_modes(),
        activities=[
            HomeActivity(),
            WorkActivity(value_of_time=5.0),
            OtherActivity(population=pop),
        ],
        surveys=[emp],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(
                n_steps=2,
                n_steps_per_cost_update=0,
                seed=0,
            ),
            periods=GroupDayTripsPeriodParameters(simulate_weekend=False),
            outputs=GroupDayTripsOutputParameters(
                cache_step_events=True,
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

    dynamic = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=pop,
        modes=build_modes(),
        activities=[
            HomeActivity(),
            WorkActivity(
                value_of_time=mobility.ParameterValue.by_step(
                    {1: 5.0, 2: 50.0},
                ),
            ),
            OtherActivity(population=pop),
        ],
        surveys=[emp],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(
                n_steps=2,
                n_steps_per_cost_update=0,
                seed=0,
            ),
            periods=GroupDayTripsPeriodParameters(simulate_weekend=False),
            outputs=GroupDayTripsOutputParameters(
                cache_step_events=True,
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

    static_run = static._cohort_run("weekday")
    dynamic_run = dynamic._cohort_run("weekday")

    assert dynamic_run.initial_iteration_state.inputs_hash == static_run.initial_iteration_state.inputs_hash
    # The coordinated run identity includes the full scenario and its future
    # parameter values, even when their first-step values are identical.
    assert dynamic_run.iteration_state_assets[0].inputs_hash != static_run.iteration_state_assets[0].inputs_hash
    assert dynamic_run.iteration_state_assets[1].inputs_hash != static_run.iteration_state_assets[1].inputs_hash

    static_plan_steps = static_run.table("plan_steps")
    dynamic_plan_steps = dynamic_run.table("plan_steps")
    static_transitions = static_run.table("transitions")
    dynamic_transitions = dynamic_run.table("transitions")

    assert static_plan_steps.height > 0
    assert dynamic_plan_steps.height > 0
    assert static_transitions.height > 0
    assert dynamic_transitions.height > 0
    static_iter_2 = static_transitions.filter(pl.col("step") == 2)
    dynamic_iter_2 = dynamic_transitions.filter(pl.col("step") == 2)

    assert static_iter_2.height > 0
    assert dynamic_iter_2.height > 0

    static_utility_sum = static_iter_2["utility_to"].sum()
    dynamic_utility_sum = dynamic_iter_2["utility_to"].sum()

    assert dynamic_utility_sum != pytest.approx(static_utility_sum)
