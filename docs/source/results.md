# Results and indicators

You can configure grouped day trips first, then declare results in a batch.
The batch plans its outputs together. `explain()` inspects the work without
building assets or advancing the simulation; `compute()` returns a dictionary
with the same names. If a detailed plan requires unresolved inputs, the preview
explains the reason and shows a conservative full-cohort estimate.

```python
import mobility

day_trips = mobility.PopulationGroupDayTrips(
    population=population,
    modes=[car, walk, bicycle],
    activities=activities,
    surveys=[survey],
    scenarios=scenarios,
)

trips = mobility.outputs.trip_count(
    day_trips, scenario="project", steps=1, by_variable="mode",
)
batch = mobility.batch(
    trips=trips,
    time=mobility.outputs.travel_time(day_trips, scenario="project", steps=2),
    costs=mobility.outputs.transport_costs(day_trips, scenario="project", steps=1),
    rows=mobility.outputs.plan_steps(day_trips, scenario="project", steps=1),
)
plan = batch.explain()
results = batch.compute()
results["rows"].close()  # Close a raw table after its last use.
```

The model's scenarios define the simulation cohort. An output's `scenario`
selects rows to return; it does not remove other scenarios from the pooled
simulation. A batch containing only free-flow transport costs does not advance
the simulation. Use `mobility.outputs.asset(asset)` to include another Mobility
asset in the batch. Calculate additional summaries from the returned results.
Raw `plan_steps` and `transitions` tables own temporary files until closed.
Use `mobility.outputs.transitions(day_trips, steps=1)` to select recorded
transition events for a step; recording requires `cache_step_events=True`.

You can also request one asset without running a trip simulation:

```python
batch = mobility.batch(zones=mobility.outputs.asset(transport_zones))
transport_zone_data = batch.compute()["zones"]
```

An asset no longer has a public `.get()` method. Add each value you need to
the batch; its dependencies are prepared automatically. Reusable files can be
used by a later batch even when they were not returned by the first one.
Returned tables backed by temporary files remain readable until you call
`close()`. Returned temporary file paths also have a `close()` method.

## Planning results

If you previously passed `outputs` to `PopulationGroupDayTrips`, create the
model without that argument, pass the model as the first argument to each
`mobility.outputs` declaration, and put the named declarations in
`mobility.batch(...)`. Replace `model.get()` with `batch.compute()` and
`model.explain()` with `batch.explain()`.

Declare outputs from a configured model and give them names in a batch. The
batch can share work across requests, and `compute()` returns those names.
Metric tables are cached; raw tables are transient. Requesting initial demand
groups alone does not run the behavior model.

Exporting Plotly plots as images, or rendering animation frames, requires a
compatible browser. See [Plotly's static image export documentation](https://plotly.com/python/static-image-export/)
for setup. Returning a plot as a figure does not require a browser.

When every requested simulation output selects numbered steps, the model can
stop after the highest selected step. Requests for the final result, full
history, or captured transition events run all configured steps.

`explain()` describes the expanded scenarios, seeds, selected
steps, inputs, current cache status and planned result storage. The pooled runs can
share candidate plans, so a scenario simulated together with others can have
different results from the same scenario simulated alone. Output filters and
plot display options do not change the expanded scenarios.

## Waterfalls and diagnostic views

A transition waterfall requires `GroupDayTripsOutputParameters(cache_step_events=True)`.
Declare separate summary, detail and plot views to share the same calculation:

```python
mobility.outputs.transition_waterfall(day_trips, quantity="utility", view="summary")
mobility.outputs.transition_waterfall(day_trips, quantity="utility", view="detail")
mobility.outputs.transition_waterfall(day_trips, quantity="utility", view="plot", steps=[2, 4])
```

The full captured transition history establishes the step-zero baseline. A
`steps` selection filters the displayed steps after that calculation, so a
later utility step does not become the baseline. `explain()` reports whether
event capture is enabled. Table views include scenario, sensitivity case, day
type and replication. Plot output is a figure for one run or a dictionary
keyed by `(scenario, sensitivity_case, day_type, replication)` for several.

`outputs.calibration_loss`, `outputs.trip_pattern_entropy` and
`outputs.trip_count_distribution` provide diagnostic views. Use
`view="history"` to read recorded step metrics. For calibration loss the
recorded `total_loss` includes trip-count loss; a recomputed calibration summary
reports calibration loss alone. History views reject `epsilon` and
`group_columns`, which apply to supported recomputed views. Use `steps` to
select recorded or recomputed steps.

Step diagnostics are not recorded by default. Requesting a history or
`step_metrics` output records diagnostics during that calculation. To keep them
for later requests even when they are not among the outputs, set
`GroupDayTripsOutputParameters(record_step_metrics=True)`. If history was not
recorded previously, requesting it may run the missing steps again; valid
checkpoints can supply earlier state. Reading an already cached output does not
run the simulation or create diagnostic records.

Each diagnostic table carries `scenario`, `sensitivity_case`, `day_type`,
`replication` and `step` columns. The remaining columns depend on its view:

| Declaration | Recomputed views | Recorded history |
| --- | --- | --- |
| `calibration_loss` | `expected_marginals`, `observed_marginals`, `comparison`, `metric_losses`, `total_loss`, `marginal_losses`, `total_loss_for_group`, `summary` | `total_loss`, `activity_loss`, `distance_bin_loss`, `time_bin_loss`, `mode_loss`, and `trip_count_loss` when recorded |
| `trip_pattern_entropy` | `expected_distribution`, `observed_distribution`, `comparison`, `expected_entropy`, `observed_entropy`, `summary` | `observed_entropy` |
| `trip_count_distribution` | `expected_distribution`, `observed_distribution`, `comparison`, `total_loss`, `summary` | `trip_count_loss` |

For example, `mobility.outputs.calibration_loss(day_trips, view="comparison", group_columns=["mode"])`
compares modeled and survey marginals by mode; `view="total_loss_for_group"`
returns a `total_loss_for_group` column. Supported calibration grouping columns
are `activity`, `distance_bin`, `time_bin` and `mode`. Distribution comparisons
include modeled and expected values or probabilities, while scalar views return
a column named for the requested view. `epsilon` defaults to `1e-9` for
calibration and trip-count loss and `1e-12` for entropy.

## Comparing scenarios

Compare scenarios within one configured model using a scenario reference:

```python
mobility.outputs.trip_count(day_trips,
    by_zone="home_zone", by_variable="mode", steps=[1, 2],
    reference=("scenario", "default"),
)
```

Each replication is compared with the same replication of the reference
scenario. The result reports the mean and sample standard deviation of paired
absolute and relative gaps, plus the number of contributing pairs. Relative
gaps use the signed reference as the denominator and are undefined when it is
zero. `n_pairs` counts all pairs, while `n_relative_pairs` counts pairs with a
defined relative gap. Standard deviations are undefined with fewer than two
contributing pairs. Use `per_replication=True` to inspect paired values and seeds.
For comparison plots and zone maps, `change="relative"` displays relative
changes; the default `change="absolute"` displays signed gaps.
Comparisons with independent models and explicit replication pairs are not
supported. Fixed external observations remain available as references.

## Mode-share evolution

For separate maps of selected steps, use for example
`mobility.outputs.zone_map(day_trips, metric="modal_share", mode="car", by_zone="home_zone", steps="all")`.
It also accepts scenario references,
`inner_zones_only`, `color_range`, `clamp_outliers`, and map label settings.
It returns a figure for one scope or a dictionary keyed by scenario,
sensitivity case, day type and step. An explicit `destination` path template
exports each figure; templates for multiple maps must identify each scope.
Map titles include a global value or paired change computed from the relevant
trip or population totals where supported. Global annotations are omitted for
non-modal metric-total normalization, whose map shares do not define a single
global value.

`mobility.outputs.modal_share_evolution(day_trips, steps="all", modes=[...])` returns trip counts
and mode shares for each selected step. Public-transport modes are grouped by
default before the share is calculated. Set `aggregate_public_transport=False`
to keep them separate. Add a scenario `reference` to
calculate paired changes, and use `output="plot"` for a stacked-bar or line
chart. Modal-share changes are differences in percentage points, shown as `pp`
in comparisons. To compare sensitivity cases in the same scenario, use for example
`reference=("scenario", "default", "base")`. The same selector works for
metric, demand-group, zone-map and animation comparisons; the selected
reference case is included in the output with a zero change against itself.

`mobility.outputs.od_flows(day_trips, mode="public_transport", steps="last")` returns the largest
origin–destination flows, excluding trips within one zone by default. Set
`include_intrazonal=True` to include them. Use `output="plot"` for a map, with
`color`, `opacity`, `zones_color`, and optional `label_data`, `label_sizes` and
`label_color` to control its appearance. `mode="count"` returns unweighted
plan-step row counts by mode. A plot is exported only when `destination` is set.
For labels ranked by represented departures, request `plan_steps`, transport
zones and the study area in the same batch. Pass their returned values to
`mobility.reports.prominent_cities(rows, zones, study_area)`, then use the
returned GeoDataFrame as `label_data`.

```python
batch = mobility.batch(
    rows=mobility.outputs.plan_steps(day_trips, steps=1),
    zones=mobility.outputs.asset(transport_zones),
    area=mobility.outputs.asset(transport_zones.study_area),
)
results = batch.compute()
labels = mobility.reports.prominent_cities(results["rows"], results["zones"], results["area"])
results["rows"].close()
```

## Network geometry and animations

`mobility.outputs.routing(day_trips, routes)` and `mobility.outputs.public_transport_network(day_trips)` return
geospatial data without running the behavior model. `mobility.outputs.car_traffic(day_trips)`
uses the selected simulation steps. Add `destination="path.gpkg"` for an
explicit GeoPackage export. For multiple scenarios, replications or steps,
include placeholders such as `{scenario}`, `{replication}` and `{step}` in the
destination so every file has a distinct path. Existing files are protected
unless `overwrite=True` is supplied.

`mobility.outputs.modal_share_delta_animation(day_trips, reference=..., modes=[...])` returns GIF
bytes keyed by scenario, sensitivity case, day type and mode. Supply a destination
template ending in `.gif` to export the animations. `explain()` reports the
requested exports and required simulation work without rendering them.

## Raw tables and their lifetime

`mobility.outputs.plan_steps(day_trips)`, `demand_groups()`, `costs()`, `transitions()`,
`step_metrics()` and `adaptive_search_diagnostics()` declare raw tables.
Many accept `steps="last"`, `steps="all"`, a step number or a list of steps,
and `columns=[...]` to limit the returned columns. Unknown columns are errors.

Raw tables own temporary files in the project data folder. Their views share
the same lifetime; closing one closes the owner and its views. `collect()`
returns an independent Polars DataFrame, while `save()` writes a persistent
Parquet file:

```python
import polars as pl

car_steps = plan_steps.filter(pl.col("mode") == "car").collect()
plan_steps.save("plan_steps.parquet")
plan_steps.close()
```

`filter`, `select`, `sort` and `group_by(...).agg(...)` can operate on views
before collecting. Large tables can need substantial temporary disk space. Set
`mobility.set_params(temporary_disk_limit_gb=20)` to limit Mobility-managed
temporary files; Polars spill and some external-tool scratch files are not
fully covered by that limit.

## Common indicators

Use the following declarations in a batch, using the `day_trips` model above:

```python
{
    "trips": mobility.outputs.trip_count(day_trips, by_variable="mode"),
    "distance": mobility.outputs.travel_distance(day_trips, by_variable="mode"),
    "time": mobility.outputs.travel_time(day_trips, by_variable="activity"),
    "cost": mobility.outputs.cost(day_trips, by_variable="mode"),
    "emissions": mobility.outputs.ghg_emissions(day_trips, by_variable="mode"),
}
```

Metrics are population-weighted: trip counts sum represented people, while
distance, time, cost and emissions weight each trip by represented people.
With several replications, metrics report the mean and, where available, the
standard deviation across replications. Typical units are represented trips,
passenger-kilometres, passenger-hours, the generalized-cost units configured by
the modes, and kgCO2e when emission factors use kgCO2e per passenger-kilometre.

`by_variable` can select dimensions such as `mode`, `activity`,
`distance_bin`, `time_bin` or `csp`. `by_zone` accepts `home_zone`,
`origin_zone` or `destination_zone`. Use `inner_zone_residents_only=True` to
focus on residents inside the study perimeter. See [definitions](definitions.md)
for survey categories.

Normalize indicators per represented person or as shares:

```python
{
    "distance_per_person": mobility.outputs.travel_distance(day_trips,
        by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
    ),
    "mode_share": mobility.outputs.trip_count(day_trips,
        by_variable="mode", normalize_by="metric_total", normalize_scope="study_area",
    ),
}
```

Use `output="plot"` for a supported chart or map. Plot requests are resolved
with the other outputs; table and plot requests for the same metric share its
calculation. A plot normally shows the base sensitivity case for each scenario.
Set `show_sensitivity=True` to show separate scenario and sensitivity-case
series. Some plots can be crowded with many cases.

## Scenarios and sensitivity

Pass the declared `mobility.Scenario` objects to `PopulationGroupDayTrips`
as `scenarios=[...]`. Omit it for the default scenario. Enabled scenarios run
together for every seed; include the reference scenario when requesting a gap:

```python
{
    "distance_gap": mobility.outputs.travel_distance(day_trips,
        by_variable="mode", reference=("scenario", "default"),
    ),
}
```

The default reference view is the scenario minus reference gap. Use
`reference_view="values"` to request both values. Some indicators also
support `reference="external"` for comparison with the travel survey.

`SensitivityValue` declarations in model inputs add the base and declared
one-parameter-at-a-time variations to every declared scenario. Their
cases appear in metric and raw tables under `sensitivity_case`. Generated
names identify supported mode-cost, mode-routing and activity parameters;
other unnamed parameter locations currently require an explicit name.
`explain()` shows the cases and number of scenario/case/seed members before
execution. Adding sensitivity values can therefore increase work even when a
plot hides the variations.

Metrics are averaged across replications by default. Request
`mobility.outputs.trip_count(day_trips, by_variable="mode", per_replication=True)` to keep one
value per seed. Per-replication scenario comparisons return the paired
values and replication indices in a table. A paired uncertainty cannot be
inferred from separately averaged values alone.

## Diagnostics and first checks

For a new model, request indicators and diagnostics together:

```python
{
    "trips": mobility.outputs.trip_count(day_trips, by_variable="mode"),
    "distance": mobility.outputs.travel_distance(day_trips, by_variable="mode"),
    "emissions": mobility.outputs.ghg_emissions(day_trips, by_variable="mode"),
    "step_metrics": mobility.outputs.step_metrics(day_trips, steps="all"),
    "immobility": mobility.outputs.immobility(day_trips, reference="external"),
    "activity_durations": mobility.outputs.activity_duration_distribution(day_trips, reference="external"),
    "activity_time": mobility.outputs.activity_time_series(day_trips, reference="external"),
    "parameters": mobility.outputs.parameters(day_trips),
}
```

`mobility.outputs.travel_indicators(day_trips, by_variable="mode")` returns trip counts, travel
time and distance together, compared with the survey and normalized by the
modeled inner-zone population. Set `normalize=False` for totals, or omit
`by_variable` for a country-level table. `output="plot"` provides a grouped
comparison for one step; an explicit `destination` exports the figure.

For activity durations and time series, set `inner_zone_residents_only=True`
to compare only residents of inner zones in both the model and survey. The
survey comparison can also be requested for selected earlier steps. Use
`output="plot", plot_mode="activity_panels"` on the time series to compare
model and survey occupancy in one panel per activity.

Recomputed calibration, entropy and trip-count diagnostics also accept
`observed_plan_steps` as an unscoped Polars DataFrame or an asset that returns
a Polars frame. The same supplied data is used for each selected scenario,
replication and step. Calibration uses canonical calibration plan-step columns;
entropy and trip-count diagnostics use raw ordered plan steps. A DataFrame is
snapshotted and identified by its content, so an observed-only calculation does
not need to run the simulation. Recorded `view="history"` and expected-only
views do not accept this option.

`mobility.outputs.immobility(day_trips, reference="external", steps="all")` compares each step
with the survey. Use `output="plot"` with one selected step for a comparison
by country and socio-professional category. For demand-group trip counts,
`inner_zone_residents_only=True` selects inner-zone residents, and
`output="plot"` maps trips per person; `mask_outliers=True` hides values
outside 1.5 interquartile ranges on that map.
The same `mask_outliers` option is available for opportunity-occupation maps.
The quartiles include zones without a value as zero.

Exports in one `get()` call are staged before publication. If publishing fails,
the batch is rolled back; if restoring a replaced file also fails, the error
identifies the retained backup so it can be recovered.

`mobility.outputs.demand_group_metric(day_trips, metric="travel_distance")` returns weighted
totals and per-person values by home zone, CSP and car ownership. The metric
can be `trip_count`, `travel_distance`, `travel_time`, `cost` or
`ghg_emissions`. It accepts scenario references and `per_replication=True`; comparisons report the number of pairs and
the standard deviation of their gaps. For a zone-level map, request
`mobility.outputs.zone_map(day_trips, metric="travel_distance", normalize_by="person_count",
normalize_scope="zone", mask_outliers=True)` alongside the table.

Check that totals and distances are plausible, expected modes and zones are
present, and diagnostics behave consistently across steps. Survey comparisons
are a first screen, not a replacement for validation against independent local
observations. Parameter reports are returned as pandas DataFrames; raw model
tables use the managed table interface described above.

## Usual workplaces in France

Use this reference to inspect where employed residents of complete French
communes usually work. It uses the 2019 INSEE MOBPRO census weights and sums
all transport modes, including no transport. It does not need a trip run.

```python
import mobility

workplaces = mobility.FrenchUsualWorkplaces(["fr-87085"])
reference = mobility.batch(
    workplaces=mobility.outputs.asset(workplaces),
).compute()["workplaces"]
print(reference["pairs"])
print(reference["coverage"])
print(reference["unresolved"])
```

`pairs` contains weighted people for each known home and workplace commune,
including the same commune and destinations outside the selected area.
`coverage` gives total, known and unresolved people per home commune; a missing
value means no source records were found for that commune, so its coverage is
unknown. `unresolved` gives the original foreign and workplace codes and their
weighted people. Check that known and unresolved people add to the total.

Use 2019 commune codes and complete communes. Paris, Lyon and Marseille are
reported as whole communes; their arrondissement workplace codes are combined
into their parent commune. Do not select individual arrondissements or partial
communes. No conversion is made for commune changes after 2019. Swiss workplace
codes are mapped where the configured INSEE/BFS mapping permits it; other
foreign and missing codes remain unresolved. The source and mapping are
retrieved on first use and the prepared result is cached.

To compare with a configured grouped day-trip model, request an estimate in a
batch. This reads the final selected plans for each scenario and replication.

```python
comparison = mobility.batch(
    workplaces=mobility.outputs.usual_workplace_comparison(
        day_trips, home_communes=["fr-87085"]
    ),
).compute()["workplaces"]
print(comparison["pairs"])
print(comparison["coverage"])
```

The estimate uses the INSEE 2019 employed resident count for each home commune.
For each weighted daily plan with a work stop, it selects the longest work
activity; ties use the earliest sequence step. It applies the resulting
weighted destination shares to the commune's employed resident count for each
replication, then averages those counts. The modelled estimate is not a
persistent workplace assignment. It assumes workers with a work activity in the
selected day represent the workplace distribution of all employed residents.
There is no model estimate for an origin without work plans, employment counts,
or home zones. A cutout or a visibly partial commune is rejected.

For example, if a commune has 600 employed residents and the model work-plan
weights are 70% within the commune and 30% elsewhere, the estimated counts are:

| Workplace | Model people | Model share |
| --- | ---: | ---: |
| Home commune | 420 | 70% |
| Another commune | 180 | 30% |

`pairs` gives reference and estimated people, their shares, the signed gap
(model minus reference), and the number of contributing replications. Shares
use the full employed or reference resident totals, including unresolved
destinations. `per_replication` retains known destinations for each replication;
`coverage` gives employed totals, work-plan weights, unresolved model people
and the availability status. An absent pair is only set to zero where that
side has no unresolved destinations. Check coverage before interpreting gaps.

The model uses related census job counts as work opportunities. The reference
therefore does not provide a fully independent comparison. Existing work flows
remain available for country and mode inputs, and daily OD flows describe
trips rather than usual workplaces.
## Usual workplaces in Switzerland

Use the same comparison for complete Swiss municipalities, or select French and
Swiss home communes together:

```python
workplaces = mobility.batch(
    comparison=mobility.outputs.usual_workplace_comparison(
        day_trips, home_communes=["fr-87085", "ch-1"]
    ),
).compute()["comparison"]
print(workplaces["pairs"])
print(workplaces["coverage"])
```

Swiss reference counts are from the BFS register-based 2020 home-to-workplace
workbook, using municipalities as at 18 October 2020. Its definition of an
employed person is based on AVS contributions. The model's Swiss workplace
shares use known Swiss work destinations in daily work plans. The comparison
scales these shares to the published BFS domestic total; it does not use the
Swiss work-opportunity active-population estimate or the legacy flow's `car`
label. Foreign model work is excluded from that domestic denominator and its
share is reported separately.

BFS suppresses counts below five (`X`) and groups small flows into other
municipalities within a canton (commune code 7777), then other cantons (77).
For each home, the comparison keeps published numeric destinations and maps
other known Swiss destinations to the published numeric canton pool, then the
other-cantons pool where needed. A suppressed row remains unavailable; it is
not a measured zero. For example, with 100 published domestic workers and
model shares of 60% in the home municipality and 40% in a published pool,
the estimated counts are 60 and 40 people.

Check `coverage` for the foreign share, unknown destinations, and Swiss
destinations that could not be matched to a published category. Gaps are
unavailable when destinations cannot be classified. When a suppressed pool
prevents recovery of the published total, numeric reference counts and model
domestic shares remain visible, but scaled people and gaps are unavailable.
The model shares describe a selected day, not persistent workplace assignments.
