"""Compare a car-cost scenario in one shared batch around Limoges."""

import dotenv
import mobility


dotenv.load_dotenv()
mobility.set_params()

zones = mobility.TransportZones("fr-87085", radius=10.0)
population = mobility.Population(zones, sample_size=10)
car = mobility.CarMode(
    zones,
    generalized_cost_parameters=mobility.GeneralizedCostParameters(
        cost_of_distance=mobility.ParameterValue.by_scenario(default=0.1, project=0.2),
    ),
)
model = mobility.PopulationGroupDayTrips(
    population=population,
    modes=[car, mobility.WalkMode(zones)],
    activities=[mobility.HomeActivity(), mobility.WorkActivity(), mobility.OtherActivity(population=population)],
    surveys=[mobility.EMPMobilitySurvey()],
    scenarios=[mobility.Scenario(name="default"), mobility.Scenario(name="project")],
    parameters=mobility.GroupDayTripsParameters(
        run=mobility.GroupDayTripsRunParameters(n_steps=2),
        mode_sequences=mobility.GroupDayTripsModeSequenceParameters(mode_sequence_search_parallel=False),
    ),
)

trips = mobility.outputs.trip_count(model, scenario="project", steps=1, by_variable="mode")
work = mobility.batch(
    trips=trips,
    travel_time=mobility.outputs.travel_time(model, scenario="project", steps=2, by_variable="mode"),
    costs=mobility.outputs.transport_costs(model, scenario="project", steps=1),
    count_rows=mobility.outputs.derived(trips, lambda frame: frame.height),
)
print(work.explain())
results = work.compute()
print(results["trips"])
print(results["travel_time"])
print(results["costs"])
print("Trip-count rows:", results["count_rows"])
