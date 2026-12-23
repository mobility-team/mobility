from batch_test_support import resolve_for_test

from batch_test_support import output_templates
_test_output_declaration = output_templates.parameters
import pytest

import mobility
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.surveys.france import EMPMobilitySurvey
from mobility.trips.group_day_trips import (
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsOutputParameters,
    GroupDayTripsParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)


def _build_group_day_trips(test_data, limoges_gtfs_parameters):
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
            **limoges_gtfs_parameters,
        ),
    )

    return PopulationGroupDayTrips(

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
@pytest.mark.usefixtures("internal_asset_execution")
def test_008e_group_day_trips_resumes_from_saved_iteration_checkpoint(test_data, limoges_gtfs_parameters):
    pop_trips = _build_group_day_trips(test_data, limoges_gtfs_parameters)

    run = pop_trips._run_for_scenario("weekday")
    run.remove()

    # Requesting the tables runs both steps and saves the checkpoints.
    requests = {"plan_steps": None, "transitions": None, "iteration_metrics": None}
    first = run._resolve_run_tables(requests)
    final_state_path = run.iterations.iteration(2).checkpoint_assets()[
        "current_plans"
    ].cache_path
    final_state_mtime = final_state_path.stat().st_mtime

    assert first["plan_steps"].height > 0
    assert first["transitions"].height > 0
    assert first["iteration_metrics"]["step"].to_list() == [1, 2]

    # Checkpointing is opt-in. The next identical run resumes from these saved
    # states while rebuilding its transient result tables in memory.
    rerun = _build_group_day_trips(test_data, limoges_gtfs_parameters)._run_for_scenario("weekday")
    assert rerun.final_iteration_state.inputs_hash == run.final_iteration_state.inputs_hash

    resumed = rerun._resolve_run_tables(requests)
    assert rerun.iteration_state_assets[1]._loaded_checkpoint
    plan_steps = resumed["plan_steps"]
    transitions = resumed["transitions"]
    iteration_metrics = resumed["iteration_metrics"]

    assert rerun.iterations.iteration(2).checkpoint_assets()[
        "current_plans"
    ].cache_path.stat().st_mtime == final_state_mtime
    assert plan_steps.height > 0
    assert transitions.height > 0
    assert iteration_metrics.height == 2
    assert sorted(transitions["step"].unique().to_list()) == [1, 2]
    assert iteration_metrics["step"].to_list() == [1, 2]
    assert resolve_for_test(rerun.final_iteration_state).destination_saturation.columns == [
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
