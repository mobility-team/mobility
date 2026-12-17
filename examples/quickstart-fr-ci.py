import mobility
from mobility.group_day_trips import outputs

# This file is not the actual quickstart. It is used by our CI system to ensure that the quickstart always work!

def run_quickstart_ci():
    # In CI/integration tests, test setup configures Mobility paths in conftest.py.

    # Using Limoges and a limited radius to reuse the smaller Limousin OSM extract
    transport_zones = mobility.TransportZones("fr-87085", radius=10.0)

    # Use EMP 2018-2019, the current Mobility survey source for French examples.
    survey = mobility.EMPMobilitySurvey()

    # Creating a smaller synthetic population for faster CI runs
    population = mobility.Population(transport_zones, sample_size=100)

    # Simulating trips for this population for car, walk, bicycle
    population_trips = mobility.PopulationGroupDayTrips(
        population=population,
        modes=[
            mobility.CarMode(transport_zones),
            mobility.WalkMode(transport_zones),
            mobility.BicycleMode(transport_zones),
        ],
        activities=[
            mobility.HomeActivity(),
            mobility.WorkActivity(),
            mobility.OtherActivity(population=population),
        ],
        surveys=[survey],
        outputs={
            "trip_count_by_mode": outputs.trip_count(by_variable="mode"),
            "plan_steps": outputs.plan_steps(),
            "od_flow_plot": outputs.trip_count(
                by_zone=["origin_zone", "destination_zone"], output="plot",
            ),
        },
        parameters=mobility.GroupDayTripsParameters(
            run=mobility.GroupDayTripsRunParameters(n_steps=1),
            mode_sequences=mobility.GroupDayTripsModeSequenceParameters(
                mode_sequence_search_parallel=False,
            ),
        ),
    )

    # Calculate all requested outputs together.
    results = population_trips.get()

    return {
        "weekday_plan_steps": results["plan_steps"].collect(),
        "trip_count_by_mode": results["trip_count_by_mode"],
        "od_flow_plot": results["od_flow_plot"],
    }


if __name__ == "__main__":
    run_quickstart_ci()
