
from mobility.group_day_trips.outputs import parameters as _test_output_declaration
import os
import pathlib

import geopandas as gpd
import polars as pl
import pytest
import mobility
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.runtime.r_integration.r_script_runner import RScriptRunner
from mobility.trips.group_day_trips import (
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsOutputParameters,
    GroupDayTripsParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)
from mobility.surveys.france import EMPMobilitySurvey
from mobility.transport.modes.public_transport.gtfs.gtfs_router import GTFSRouter


def _select_subway_endpoints(transport_zones: mobility.TransportZones) -> tuple[dict, dict]:
    transport_zones_df = transport_zones.get()[["transport_zone_id", "local_admin_unit_id", "geometry"]].copy()
    center_local_admin_unit_id = str(transport_zones.inputs["parameters"].local_admin_unit_id)

    center_zones = transport_zones_df.loc[
        transport_zones_df["local_admin_unit_id"] == center_local_admin_unit_id
    ].copy()
    assert not center_zones.empty, "Need at least one transport zone in the center local admin unit."

    other_zones = transport_zones_df.loc[
        transport_zones_df["local_admin_unit_id"] != center_local_admin_unit_id
    ].copy()
    assert not other_zones.empty, "Need at least two local admin units to build a synthetic GTFS line."

    center_centroids = center_zones.geometry.centroid
    other_centroids = other_zones.geometry.centroid

    closest_pair = None
    closest_distance = None
    for center_idx, center_centroid in center_centroids.items():
        distances = other_centroids.distance(center_centroid)
        target_idx = distances.idxmin()
        target_distance = float(distances.loc[target_idx])
        if closest_distance is None or target_distance < closest_distance:
            closest_pair = (center_idx, target_idx)
            closest_distance = target_distance

    assert closest_pair is not None, "Need one center/target transport-zone pair to build a synthetic GTFS line."

    center_zone = center_zones.loc[[closest_pair[0]]].copy()
    target_zone = other_zones.loc[[closest_pair[1]]].copy()

    return center_zone, target_zone


def _build_gtfs_zip(
    transport_zones: mobility.TransportZones,
    *,
    output_name: str,
    segment_travel_time: float,
) -> str:
    center_zone, target_zone = _select_subway_endpoints(transport_zones)

    centroids = gpd.GeoDataFrame(
        geometry=[
            center_zone.geometry.centroid.iloc[0],
            target_zone.geometry.centroid.iloc[0],
        ],
        crs=3035,
    ).to_crs(4326)
    center_centroid = centroids.geometry.iloc[0]
    target_centroid = centroids.geometry.iloc[1]
    feed = mobility.GTFSFeedSpec(
        agency_id="test_subway",
        agency_name="Test Subway",
        route_id="test_subway_route",
        route_short_name="TS1",
        route_type="train",
        service_id="test_subway_service",
        stops={
            "center": mobility.GTFSStopSpec(
                lon=float(center_centroid.x),
                lat=float(center_centroid.y),
                name="Center",
            ),
            "target": mobility.GTFSStopSpec(
                lon=float(target_centroid.x),
                lat=float(target_centroid.y),
                name="Target",
            ),
        },
        lines=[
            mobility.GTFSLineSpec(
                stop_ids=["center", "target"],
                segment_travel_times=[segment_travel_time],
                start_time=6.0 * 3600.0,
                end_time=9.0 * 3600.0,
                period=300.0,
                bidirectional=True,
            )
        ],
    )

    output_path = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"]) / output_name
    gtfs_zip = mobility.build_gtfs_zip(feed, output_path)

    return str(gtfs_zip)


def _build_modes(transport_zones: mobility.TransportZones, additional_gtfs_files, gtfs_sources_folder: str, *, congestion=False):
    car_mode = mobility.CarMode(transport_zones, congestion=congestion)
    walk_mode = mobility.WalkMode(transport_zones)
    bicycle_mode = mobility.BicycleMode(transport_zones)
    mode_registry = mobility.ModeRegistry([car_mode, walk_mode, bicycle_mode])

    # The synthetic GTFS line is only used to check that iteration 2 picks up
    # new GTFS inputs, so keep the access and exit walks generous enough for
    # small test areas.
    synthetic_gtfs_transfer = mobility.IntermodalTransfer(
        max_travel_time=2.0,
        average_speed=5.0,
        transfer_time=1.0,
    )
    public_transport_mode = mobility.PublicTransportMode(
        transport_zones,
        mode_registry=mode_registry,
        first_intermodal_transfer=synthetic_gtfs_transfer,
        last_intermodal_transfer=synthetic_gtfs_transfer,
        routing_parameters=mobility.PublicTransportRoutingParameters(
            gtfs_reference_date="2026-01-01",
            gtfs_sources_folder=gtfs_sources_folder,
            # These resources have no archive before the test's reference date.
            excluded_gtfs_sources=["transport_data_gouv:83830", "transport_data_gouv:84253", "transport_data_gouv:84341"],
            additional_gtfs_files=additional_gtfs_files,
            # The synthetic builder intentionally uses a 2000–2100 calendar.
            gtfs_max_calendar_distance_years=None,
            max_traveltime=10.0,
            max_perceived_time=10.0,
        ),
    )
    return [car_mode, walk_mode, bicycle_mode, public_transport_mode]


def test_cohort_restart_with_public_transport_and_congestion(test_data, gtfs_sources_folder, monkeypatch, tmp_path):
    """Resuming a shared cohort keeps its allocations and random state with both networks."""
    from polars.testing import assert_frame_equal
    from mobility.trips.group_day_trips.iterations.iterations import Iterations

    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path / "states")

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    monkeypatch.setattr(GTFSRouter, "get_gtfs_files", lambda self, stops: [])
    zones = mobility.TransportZones(local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
                                    radius=test_data["transport_zones_radius"])
    feed = _build_gtfs_zip(zones, output_name="restart-test-line.zip", segment_travel_time=300.0)
    population = mobility.Population(zones, sample_size=test_data["population_sample_size"])
    setup = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=population,
        modes=_build_modes(zones, [feed], gtfs_sources_folder, congestion=True),
        activities=[HomeActivity(), WorkActivity(), OtherActivity(population=population)],
        surveys=[EMPMobilitySurvey()], scenarios=[mobility.Scenario(name="default"), mobility.Scenario(name="project")],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(n_steps=2, n_steps_per_cost_update=1),
            outputs=GroupDayTripsOutputParameters(checkpoint_each_step=True),
            mode_sequences=GroupDayTripsModeSequenceParameters(mode_sequence_search_parallel=False),
        ),
    )
    first_run = setup._run_for_scenario("weekday")
    first_run._execute()
    coordinator = first_run.pooled_run
    expected = {key: run.iterations.iteration(2).load_state() for key, run in coordinator.runs.items()}
    coordinator._checkpoint_manifest_path(2).unlink()
    restarted = PopulationGroupDayTrips(
        population=setup.population, modes=setup.modes, activities=setup.activities,
        surveys=setup.surveys, parameters=setup.parameters,
        scenarios=list(setup.scenario_definitions.values()),
        outputs={"parameters": _test_output_declaration()},
    )
    resumed = restarted._run_for_scenario("weekday")
    assert resumed.pooled_run._prepare_checkpoint_resume() == 1
    resumed._execute()
    # Identical scenarios can share the same in-memory state asset.
    assert any(run.iteration_state_assets[0]._loaded_checkpoint
               for run in resumed.pooled_run.runs.values())
    for key, run in resumed.pooled_run.runs.items():
        assert not run.iteration_state_assets[1]._loaded_checkpoint
        actual = run.iterations.iteration(2).load_state()
        assert actual.rng_state == expected[key].rng_state
        assert_frame_equal(actual.current_plans.sort(actual.current_plans.columns),
                           expected[key].current_plans.sort(expected[key].current_plans.columns),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


def _read_cppr_graph_edges(graph_path: str | pathlib.Path, output_path: pathlib.Path) -> pl.DataFrame:
    script = RScriptRunner(pathlib.Path(__file__).with_name("read_cppr_graph_edges.R"))
    script.run(args=[str(graph_path), str(output_path)])
    return pl.read_parquet(output_path)


@pytest.mark.dependency(
    depends=[
        "tests/back/integration/test_008_group_day_trips_can_be_computed.py::test_008_group_day_trips_can_be_computed",
    ],
    scope="session",
)
def test_008d_group_day_trips_pt_intermodal_travel_times_change_with_gtfs_parameter_values(
    test_data,
    gtfs_sources_folder,
    monkeypatch,
    tmp_path,
):
    monkeypatch.setattr(GTFSRouter, "get_gtfs_files", lambda self, stops: [])

    transport_zones = mobility.TransportZones(
        local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
        radius=test_data["transport_zones_radius"],
    )
    slow_gtfs_zip = _build_gtfs_zip(
        transport_zones,
        output_name="test-slow-subway-line.zip",
        segment_travel_time=900.0,
    )
    fast_gtfs_zip = _build_gtfs_zip(
        transport_zones,
        output_name="test-fast-subway-line.zip",
        segment_travel_time=60.0,
    )

    emp = EMPMobilitySurvey()
    pop = mobility.Population(
        transport_zones,
        sample_size=test_data["population_sample_size"],
    )

    common_parameters = GroupDayTripsParameters(
        run=GroupDayTripsRunParameters(
            n_steps=2,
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
            k_mode_sequences=6,
            mode_sequence_search_parallel=False,
        ),
    )

    static = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=pop,
        modes=_build_modes(
            transport_zones,
            additional_gtfs_files=mobility.ParameterValue.by_step(
                {
                    1: [slow_gtfs_zip],
                    2: [slow_gtfs_zip],
                },
            ),
            gtfs_sources_folder=gtfs_sources_folder,
        ),
        activities=[
            HomeActivity(),
            WorkActivity(value_of_time=5.0),
            OtherActivity(population=pop),
        ],
        surveys=[emp],
        parameters=common_parameters,
    )

    dynamic = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=pop,
        modes=_build_modes(
            transport_zones,
            additional_gtfs_files=mobility.ParameterValue.by_step(
                {
                    1: [slow_gtfs_zip],
                    2: [fast_gtfs_zip],
                },
            ),
            gtfs_sources_folder=gtfs_sources_folder,
        ),
        activities=[
            HomeActivity(),
            WorkActivity(value_of_time=5.0),
            OtherActivity(population=pop),
        ],
        surveys=[emp],
        parameters=common_parameters,
    )

    static_run = static._run_for_scenario("weekday")
    dynamic_run = dynamic._run_for_scenario("weekday")
    static_costs = static_run.table("costs")
    dynamic_costs = dynamic_run.table("costs")
    dynamic_transitions = dynamic_run.table("transitions")

    pt_mode_name = "walk/public_transport/walk"
    static_pt_mode = next(
        mode for mode in static_run.transport_costs.modes
        if mode.inputs["parameters"].name == pt_mode_name
    ).for_iteration(2)
    dynamic_pt_mode = next(
        mode for mode in dynamic_run.transport_costs.modes
        if mode.inputs["parameters"].name == pt_mode_name
    ).for_iteration(2)

    static_intermodal_graph = static_pt_mode.inputs["travel_costs"].inputs["intermodal_graph"].get()
    dynamic_intermodal_graph = dynamic_pt_mode.inputs["travel_costs"].inputs["intermodal_graph"].get()

    static_edges = _read_cppr_graph_edges(static_intermodal_graph, tmp_path / "static-edges.parquet")
    dynamic_edges = _read_cppr_graph_edges(dynamic_intermodal_graph, tmp_path / "dynamic-edges.parquet")

    edge_deltas = (
        static_edges.join(
            dynamic_edges,
            on=["from_vertex", "to_vertex"],
            how="inner",
            suffix="_dynamic",
        )
        .with_columns(
            dist_delta=(pl.col("dist_dynamic") - pl.col("dist")).abs(),
            real_time_delta=(pl.col("real_time_dynamic") - pl.col("real_time")).abs(),
        )
    )

    assert static_costs.height > 0
    assert dynamic_costs.height > 0
    assert dynamic_transitions.height > 0
    assert static_edges.height > 0
    assert dynamic_edges.height > 0
    assert edge_deltas.height > 0
    assert edge_deltas.filter(
        (pl.col("dist_dynamic") < pl.col("dist"))
        & (pl.col("real_time_dynamic") < pl.col("real_time"))
        & ((pl.col("dist_delta") > 0.0) | (pl.col("real_time_delta") > 0.0))
    ).height > 0
