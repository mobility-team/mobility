# Scenarios

Scenarios are how Mobility compares different assumptions for the same territory.

Most studies start with a reference situation: the current mobility system, or a baseline agreed by the study team for a future year. Then you add one or more project scenarios: a new public transport line, a change in car cost, a speed change, a new land-use assumption, or another assumption you want to test.

In Mobility, a scenario can change parameters by scenario name and by iteration. This lets you run a reference state first, then introduce a change and observe how simulated plans react.

## Declare Scenarios

```python
scenarios = [
        mobility.Scenario(
            name="default",
            title="Reference",
            description="Current state of the mobility system.",
        ),
        mobility.Scenario(
            name="car_distance_cost",
            title="Car distance cost",
            description="Adds a distance cost to car trips.",
            reference="default",
        ),
]
```

Scenario names appear in output folders and result tables, so short names are easier to use. The title and description can be longer and more readable.

`reference` is optional. When you use it, it should point to another declared scenario, usually `default`. An enabled scenario must reference an enabled scenario. In metric calls, you still choose the comparison explicitly with `reference=("scenario", "default")`.

All enabled scenarios run together. Set `enabled=False` to keep a scenario and
its parameter values declared while leaving it out of a run. At least one
scenario must be enabled. Parameter values for undeclared scenario names raise
an error; the `default` parameter value is always allowed as a fallback. If
you omit `scenarios`, Mobility runs the `default` scenario.

## Grouped day-trip model helpers

`PopulationGroupDayTrips` no longer exposes result-planning helpers such as
`first_run`, `last_iteration`, `selected_iterations`, `transport_zones`, or
`is_weekday`. Declare the outputs you need on the model and use `get()` or
`explain()`. Keep the original population and transport zones when you need
to inspect those inputs.

## Compare free-flow transport costs

You can compare free-flow origin?destination costs without running grouped day trips.
Create `TransportCosts` from the transport modes, then choose the iteration used
to resolve their scenario-dependent values:

```python
from mobility.transport.costs.transport_costs import TransportCosts

costs = TransportCosts([car, walk])
od_costs = costs.scenario_costs(scenarios, iteration=1)
```

The table includes `scenario` and `sensitivity_case` columns. The base case is
labelled `base`. Disabled scenarios remain valid declarations but do not produce
rows. This calculation uses free-flow costs; it does not simulate traffic or
estimate congestion.

## Change A Parameter By Scenario

Use `ParameterValue.by_scenario_and_step` when a value changes by scenario:

```python
car = mobility.CarMode(
    transport_zones,
    generalized_cost_parameters=mobility.GeneralizedCostParameters(
        cost_constant=3.0,
        cost_of_distance=mobility.ParameterValue.by_scenario_and_step(
            default=0.0,
            car_distance_cost={
                1: 0.0,
                5: 0.20,
            },
        ),
        cost_of_time=mobility.CostOfTimeParameters(intercept=5.0),
    ),
)
```

In this example:

- the reference value is `0.0`,
- the `car_distance_cost` scenario also starts at `0.0`,
- from iteration 5, the `car_distance_cost` scenario uses `0.20`.

This pattern is useful when a scenario assumption should appear after a few warm-up iterations. Remember that the model still replans during those warm-up iterations unless the run parameters restrict behaviour-change phases.

Road speed modifiers use the same pattern. For example, this changes a speed
limit from iteration 5 in one scenario:

```python
speed_zone = mobility.LimitedSpeedZonesModifier(
    zones_geometry_file_path="inputs/speed-zones.gpkg",
    max_speed=mobility.ParameterValue.by_scenario_and_step(
        default=50.0,
        safer_streets={
            1: 50.0,
            5: 30.0,
        },
    ),
)

car = mobility.CarMode(
    transport_zones,
    speed_modifiers=[speed_zone],
)
```

All speed-modifier settings can vary this way, including GIS file paths. When
a selected value changes, Mobility prepares a matching modified road graph and
reuses it for later runs with the same inputs.

## Complete Small Scenario Example

This example declares a reference and a car-cost scenario, changes car distance cost from iteration 5, runs both scenarios, then compares final distance by mode.

```python
scenarios = [
        mobility.Scenario(
            name="default",
            title="Reference",
            description="Current modelled mobility system.",
        ),
        mobility.Scenario(
            name="car_distance_cost",
            title="Car distance cost",
            description="Adds 0.20 euro per kilometre to car distance cost from iteration 5.",
            reference="default",
        ),
]

car = mobility.CarMode(
    transport_zones,
    generalized_cost_parameters=mobility.GeneralizedCostParameters(
        cost_of_distance=mobility.ParameterValue.by_scenario_and_step(
            default=0.0,
            car_distance_cost={
                1: 0.0,
                5: 0.20,
            },
        ),
    ),
)
```

Pass `scenarios=scenarios` and the scenario-aware `car` mode to `PopulationGroupDayTrips`.

## Run And Read Several Scenarios

`PopulationGroupDayTrips` simulates the supplied scenarios together. It also
includes the sensitivity cases declared in the model inputs. Scenarios and
sensitivity cases share candidate plans within each replication; different
replications keep separate choice sets. Behavior, costs and results remain
separate for each member.

Adding a scenario or sensitivity case changes the expanded scenarios
and can introduce new shared plans or change the coordinated search. Results for an existing member can therefore
change when the experiment's members change, even if that member's own inputs
and seed remain the same. Keep the expanded scenarios fixed when comparing repeated results.

```python
from mobility.group_day_trips import outputs

population_trips = mobility.PopulationGroupDayTrips(
    population=population,
    modes=[car],
    activities=activities,
    surveys=[survey],
    scenarios=scenarios,
    parameters=mobility.GroupDayTripsParameters(
        run=mobility.GroupDayTripsRunParameters(n_steps=5),
    ),
    outputs={
        "distance_gap": outputs.travel_distance(
            by_variable="mode", reference=("scenario", "default"), output="plot",
        ),
    },
)
results = population_trips.get()
distance_gap = results["distance_gap"]
```

The two selected scenarios run together. Results can differ from those of a
scenario simulated alone because the shared candidate pool is different.

With a scenario reference, the result is a gap by mode. A positive gap means the selected scenario has a higher value than the reference for that row. A negative gap means it has a lower value.

## Sensitivity within scenarios

To vary a parameter in every selected scenario, wrap its base value:

```python
cost_constant = mobility.SensitivityValue.relative(3.0, changes=[-0.2, 0.2])
```

When used in a supported mode or activity parameter, Mobility derives a name
from its location. For example, a car generalized-cost constant becomes
`car.generalized_cost.cost_constant`. The base, −20% and +20% cases run with
each scenario and seed. Variations change one parameter at a time; they are
not combined with each other. Supply the same explicit `name` on compatible
values when they should vary together. Set `enabled=False` to exclude a
sensitivity from the analysis while retaining its base value. Values sharing
an explicit name must agree on whether they are enabled.

Request `outputs.trip_count(by_variable="mode", output="plot",
show_sensitivity=True)` to show each scenario and case as a separate series.
The default plot shows the base case only; tables retain all cases. Display
choices do not change the expanded scenarios. Inspect `population_trips.explain()`
before `get()` to see the cases and number of runs.

## Practical Advice

Start with a documented reference scenario and make sure it runs correctly.

Then add one project scenario at a time when possible. A short description can work when it states the modelling assumption clearly enough for another modeller to reopen the project later.

Useful scenario descriptions answer four questions:

- what changed,
- when it changed in the model,
- which year or modelling context it represents, when relevant,
- which reference it should be compared with.
