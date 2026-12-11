# Main Modelling Workflow

The main Mobility workflow is built around `PopulationGroupDayTrips`.

In a script or notebook, you first describe the territory and the people living there. Then you describe what they can do, how they can travel, and which scenarios you want to compare. Mobility then simulates daily plans and gives you indicators to inspect.

Each step can be limited for a first run, then made more detailed for a project study. In project work, keep the usual sequence visible: build a base case, document the inputs and assumptions, check the model against available evidence, run scenarios, then interpret differences with diagnostics and sensitivity tests. The [model checks page](model_checks.md) gives a more concrete checklist.

## 1. Configure Mobility

```python
import mobility

mobility.set_params(
    package_data_folder_path="path/to/shared-data",
    project_data_folder_path="path/to/project-data",
)
```

This tells Mobility where to store shared datasets and project cache files.

### Project Cache

Mobility keeps intermediate cache files in the project data folder. In a normal
Python script, `mobility.set_params(...)` automatically records which cache
files the script uses. You do not need to add anything else to the script.

Later, you can preview a cleanup:

```python
cache = mobility.ProjectCache()
print(cache.unused_files_preview())
```

`unused_files_preview()` never deletes files. It only shows what Mobility could remove.

When the preview is clear, delete the listed tracked cache files:

```python
cache.remove_unused_files()
```

`unused_files_preview()` only looks at files registered by Mobility. An unused
file is a registered cache file that no latest script or notebook run uses
anymore. You can also explicitly protect folders that should never be removed:

```python
cache.protect("exports")
cache.protect("reports")
```

In a notebook or interactive session, Mobility cannot reliably know which work
should keep cache files alive. Give that work a clear name before running the
model:

```python
cache = mobility.ProjectCache()
cache.register_cache_source("baseline notebook")
```

Untracked files are handled separately. In this context, untracked means not
registered by Mobility. On older projects, this can include old Mobility cache
files created before the registry existed, but also exports, reports, copied
input data, or any other local file. Protect the folders you want to keep, then
use the dedicated untracked-file removal:

```python
print(cache.untracked_files_preview())
cache.remove_untracked_files()
```

Mobility protects road geometry and GTFS files inside the project folder when
you declare them in a model, including their relevant sidecars. Before declaring
a file, protect it or its folder yourself if you run cleanup. Use
`cache.unprotect(path)` if you no longer want that protection. Declaring the
file again restores protection.

After saving an edit to a declared road geometry or supplied GTFS file, you can
run the same batch again. Mobility compares file size and modification time,
so it can miss edits that preserve both. Save and close GeoPackages in your
editor before running: Mobility rejects a file while its SQLite WAL or
shared-memory sidecar exists.
Existing grouped-day-trip results are recalculated once after this cache update.

If a script changed since its last registered run, Mobility will not delete
unused tracked cache files for that script. Untracked-file removal can still
run, because those files are not linked to a registered cache source.

## 2. Define The Study Area

```python
transport_zones = mobility.TransportZones(
    ["fr-74010", "fr-74133"],
    level_of_detail=1,
)
```

Transport zones are the spatial units used for population, opportunities, routing, and results.

## 3. Build Surveys And Population

```python
survey = mobility.EMPMobilitySurvey()
population = mobility.Population(transport_zones, sample_size=1000)
```

The survey describes observed travel behaviour. The population describes the people living in the study area.

## 4. Configure Modes

```python
walk = mobility.WalkMode(transport_zones)
bicycle = mobility.BicycleMode(transport_zones)
car = mobility.CarMode(transport_zones)
```

Modes describe the transport options available to the model.

## 5. Configure Activities

```python
activities = [
    mobility.HomeActivity(),
    mobility.WorkActivity(),
    mobility.OtherActivity(population=population),
]
```

Activities describe the reasons why people travel and the opportunities available at destinations.

## 6. Configure Scenarios

```python
scenarios = [mobility.Scenario(name="default", title="Reference")]
```

Start with the default reference scenario. Add project scenarios once you have at least one parameter or input that changes. The scenario page shows how to compare several scenarios.

## 7. Create The Group-Day-Trip Model

```python
population_trips = mobility.PopulationGroupDayTrips(
    population=population,
    modes=[walk, bicycle, car],
    activities=activities,
    surveys=[survey],
    scenarios=scenarios,
    parameters=mobility.GroupDayTripsParameters(
        run=mobility.GroupDayTripsRunParameters(n_steps=5),
    ),
)
```

This object is the main entry point for daily mobility modelling.

## 8. Run The Model

```python
results = mobility.batch(
    trips=mobility.outputs.trip_count(population_trips, by_variable="mode"),
).compute()
```

For a first technical check, one iteration is enough. For a project result, use more iterations and check convergence diagnostics and indicator stability before interpreting scenario effects.

## 9. Read Results

```python
trip_count = results["trips"]
```

Start with tables so units, totals, and grouping columns are explicit. Then use plots and maps to inspect spatial patterns, modal patterns, and scenario gaps.

## From Quickstart To Project Work

The quickstart is intentionally small. A project setup usually changes several things:

- a larger study area and possibly an inner reporting perimeter,
- a larger population sample,
- more iterations and sometimes several replications,
- a richer activity set,
- public transport, congestion, carpool, or project-specific mode assumptions,
- explicit scenarios and parameter reports,
- diagnostics checked before scenario conclusions are written.

Make these changes gradually. A useful project habit is to keep one script that builds the model, one place where assumptions are named, and one results section that starts with the same checks every time: totals, mode shares, distances, main OD patterns, diagnostics, and scenario gaps.
