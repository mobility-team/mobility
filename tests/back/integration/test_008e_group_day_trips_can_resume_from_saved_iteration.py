
from mobility.group_day_trips.outputs import parameters as _test_output_declaration
import pytest

import mobility
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.surveys.france import EMPMobilitySurvey
from mobility.trips.group_day_trips import (
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsOutputParameters,
    GroupDayTripsParameters,
    GroupDayTripsPeriodParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)


def _build_group_day_trips(test_data, gtfs_sources_folder):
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

    return PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=pop,
        modes=[car_mode, walk_mode, bicycle_mode, public_transport_mode],
        activities=[HomeActivity(), WorkActivity(), OtherActivity(population=pop)],
        surveys=[emp],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(
                n_steps=2,
                n_steps_per_cost_update=0,
                seed=108,
            ),
            periods=GroupDayTripsPeriodParameters(simulate_weekend=False),
            outputs=GroupDayTripsOutputParameters(
                cache_step_events=True,
                checkpoint_each_step=True,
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


@pytest.mark.dependency(
    depends=[
        "tests/back/integration/test_008_group_day_trips_can_be_computed.py::test_008_group_day_trips_can_be_computed",
    ],
    scope="session",
)
def test_008e_group_day_trips_resumes_from_saved_iteration_checkpoint(test_data, gtfs_sources_folder):
    pop_trips = _build_group_day_trips(test_data, gtfs_sources_folder)
    run = pop_trips._cohort_run("weekday")
    run.remove()

    run._execute()
    first_plan_steps = run.table("plan_steps")
    first_transitions = run.table("transitions")
    first_iteration_metrics = run.table("iteration_metrics")
    final_state_path = run.iterations.iteration(2).checkpoint_assets()[
        "current_plans"
    ].cache_path
    final_state_mtime = final_state_path.stat().st_mtime

    assert first_plan_steps.height > 0
    assert first_transitions.height > 0
    assert first_iteration_metrics["step"].to_list() == [1, 2]

    # Checkpointing is opt-in. The next identical run resumes from these saved
    # states while rebuilding its transient result tables in memory.
    rerun = _build_group_day_trips(test_data, gtfs_sources_folder)._cohort_run("weekday")
    assert rerun.final_iteration_state.inputs_hash == run.final_iteration_state.inputs_hash

    rerun._execute()
    plan_steps = rerun.table("plan_steps")
    transitions = rerun.table("transitions")
    iteration_metrics = rerun.table("iteration_metrics")

    assert rerun.iterations.iteration(2).checkpoint_assets()[
        "current_plans"
    ].cache_path.stat().st_mtime == final_state_mtime
    assert plan_steps.height > 0
    assert transitions.height > 0
    assert iteration_metrics.height == 2
    assert sorted(transitions["step"].unique().to_list()) == [1, 2]
    assert iteration_metrics["step"].to_list() == [1, 2]
    assert rerun.final_iteration_state.get().destination_saturation.columns == [
        "activity",
        "to",
        "opportunity_capacity",
        "opportunity_occupation",
        "capacity_ratio",
        "destination_soft_capacity_factor",
        "k_saturation_utility",
        "destination_shadow_price",
        "destination_sampling_overload_gamma",
        "destination_sampling_min_attraction_factor",
        "destination_sampling_attraction_factor",
    ]
    assert {
        "total_loss",
        "activity_loss",
        "distance_bin_loss",
        "time_bin_loss",
        "mode_loss",
        "observed_entropy",
        "mean_utility",
        "mean_trip_count",
        "mean_travel_time",
        "mean_travel_distance",
        "excess_occupation_share",
    }.issubset(set(iteration_metrics.columns))
    assert iteration_metrics["mean_utility"].null_count() == 0
    assert iteration_metrics["mean_trip_count"].null_count() == 0
    assert iteration_metrics["mean_travel_time"].null_count() == 0
    assert iteration_metrics["mean_travel_distance"].null_count() == 0
    assert iteration_metrics["excess_occupation_share"].null_count() == 0
