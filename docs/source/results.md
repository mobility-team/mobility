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
    day_trips, scenarios="project", steps=1, by_variable="mode",
)
batch = mobility.batch(
    trips=trips,
    time=mobility.outputs.travel_time(day_trips, scenarios="project", steps=2),
    costs=mobility.outputs.transport_costs(day_trips, scenarios="project", steps=1),
    rows=mobility.outputs.plan_steps(day_trips, scenarios="project", steps=1),
)
plan = batch.explain()
results = batch.compute()
results["rows"].close()  # Close a raw table after its last use.
```

The model's scenarios define the simulation cohort. For outputs that support
scenario selection, use `scenarios="project"` for one scenario or
`scenarios=["project", "alternative"]` for several. The default, `None`, uses
the output's usual selection. This filters the returned results while the
pooled simulation still runs the configured cohort. Replace `scenario=` with
`scenarios=` when updating older calls. A batch containing only free-flow
transport costs does not advance the simulation. Use
`mobility.outputs.asset(asset)` to include another Mobility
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

## Comparing trip metrics with the input survey

Use `compare_with="survey"` with `trip_count`, `travel_distance` or
`travel_time` to see model and survey values in the same table. Mobility uses
the configured survey for each country and the model's day type.

```python
results = mobility.batch(
    trip_rate=mobility.outputs.trip_count(
        day_trips, normalize_by="person_count", compare_with="survey",
    ),
    coverage=mobility.outputs.survey_reference_population_coverage(day_trips),
).compute()
```

In the example, `trip_rate` is in trips per resident of the study population.
The signed gap is the model value minus the survey value. The relative gap is
that difference divided by the survey value, or null when the survey value is
zero. For `normalize_by="metric_total"`, both shares are fractions and
`gap_pp` is their difference in percentage points.

Both survey and scenario comparisons also accept `output="plot"` and
`output="markdown"`. For example:

```python
share_plot = mobility.batch(
    shares=mobility.outputs.trip_count(
        day_trips, scenarios="project", by_variable="mode",
        normalize_by="metric_total", compare_with="survey", output="plot",
    ),
).compute()["shares"]
```

![Illustrative comparison of modeled and survey trip shares by mode](images/comparison-formats-example.png)

The plot uses the same modeled and reference values as the table. Hover over a
model bar to see its difference; share differences are in percentage points.
Plot one scenario, sensitivity case, day type and step at a time; zone grouping
is not supported. Markdown includes the table columns and source information,
and uses an em dash for missing values. A missing plot value has no bar.

The coverage table is numeric and has one row per home zone. Mobility first
tries the same urban-area category, socio-professional category and household
car ownership. It then pools across urban-area categories, across both urban-area
and socio-professional categories, or across the whole country for that day
type. The coverage table gives the represented population at each level.

The model starts and ends each simulated day at home. A day with an activity
away from home therefore needs at least two trips. The survey preparation keeps
eligible mobile diaries with at least two trips. The reference combines their
travel with the survey's separate estimate of how many residents stayed home.
This estimate is by country, socio-professional category and day type. The
`reference_uses_immobility_estimate` column indicates when it was used.
If eligible survey days or required immobility estimates are unavailable,
the survey value and gap are null and `reference_status` indicates the reason.

The table gives the source and its role. Matching the input survey shows how
closely the model reproduces a source used to supply activity schedules.
It is a comparison of the model with that input.

## Comparing scenarios

Compare a policy with an enabled reference scenario from the same model:

```python
comparison = mobility.batch(
    trips=mobility.outputs.trip_count(
        day_trips, scenarios="project", by_variable="mode",
        compare_with=mobility.Scenario(name="default"),
    ),
).compute()["trips"]
```

This example assumes `day_trips` declares enabled `default` and `project`
scenarios. The table matches replications, steps, day types and sensitivity
cases. It reports both means, their difference (`gap`), its paired sample
standard deviation (`gap_std`), and the number of contributing pairs
(`n_pairs`). For totals, `relative_gap` is the difference between the means divided by the
reference mean. For example, pairs of 10 to 20 and 100 to 80 trips give means
of 55 baseline and 50 policy trips, a change of -5 trips, a relative change of
`(50 - 55) / 55 = -9.1%`, two pairs, and a paired standard deviation of 21.2 trips.
This can differ from the average of percentages
calculated separately for each seed. A zero reference mean gives a null
relative gap, but those pairs still contribute to the means and count. A pair
with an undefined value is excluded from both means; a group with no defined
pairs has null means and zero pairs. The sample standard deviation is null
when fewer than two pairs contribute.

For metric-total shares, the means remain fractions. `gap_pp` and `gap_std_pp`
give the paired mean change and its sample standard deviation in percentage
points, with no relative-change statistic. For example, 20% to 25% is a
change of +5 percentage points.

`compare_with` supports summary tables, plots and Markdown for `trip_count`, `travel_distance`
and `travel_time`. Select one or more scenarios with `scenarios`, or omit it to
include all scenarios, including the reference. It supports totals and metric-total
shares for the study area; person normalization and zone-normalized shares
are not yet supported. Per-replication tables, zone maps and explicit reference
sensitivity cases still use the tuple reference API described below.

The older `reference=("scenario", "default")` tables keep their existing
results during the warning period. Each replication is compared with the same
replication of the reference scenario, and their relative gaps are averaged. Relative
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

Compare activity duration bins with the input survey:

```python
duration = mobility.batch(
    duration=mobility.outputs.activity_duration_distribution(
        day_trips, compare_with="survey", bin_width_minutes=60,
    ),
).compute()["duration"]
```

Rows represent an activity and a duration bin in hours for each scenario,
sensitivity case, day type and step. Bins are left-inclusive and right-exclusive;
the default width is 15 minutes. `probability` is the weighted share of visits
to that activity in the bin, averaged across replications with at least one
such visit. It is not a share of people. `probability_reference` uses the same
bin definition for weighted eligible survey diaries. A model share of 0.25 and
survey share of 0.10 gives `gap_pp=15.0` percentage points.

The survey uses eligible mobile diaries for the selected weekday or weekend,
with at least two retained trips and at most ten retained steps before midnight.
It weights respondent days by their survey weights and represented population groups.
Matching starts with country, urban category, socio-professional category and
car ownership, then pools categories within the country as needed. This duration
reference does not add the separate immobility estimate used by trip metrics;
stay-at-home residents are therefore not represented in the same way as in a
full-population comparison. The overnight final home stay is excluded; daytime
home stops remain. This is a comparison with an input survey, not an independent
validation. `reference_sources` identifies the inputs.

When a population group has no survey support, reference values and gaps are
null with `reference_status="population_uncovered"`. If an activity has no
survey visits, its reference is null with `reference_status="activity_unavailable"`;
a missing bin within an observed activity has zero share. `model_status`
likewise identifies an activity with no modeled visits. Set
`inner_zone_residents_only=True` to restrict the resident population on both
sides. The new comparison supports summary tables only; the existing
`reference="external"` table and plot remain available.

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

Compare the fraction of inner-zone residents who made no trips with the survey:

```python
comparison = mobility.batch(
    immobility=mobility.outputs.immobility(day_trips, compare_with="survey"),
)
comparison.explain()  # Plan the work without running the simulation or reading survey values.
immobility = comparison.compute()["immobility"]
```

Each row represents a scenario, sensitivity case, day type, step, country and
socio-professional category (CSP). `p_immobility` is the weighted fraction of
represented residents with no trips, averaged across replications. The survey
reference uses the country, CSP and weekday or weekend estimate. `gap_pp` is
the model fraction minus the survey fraction in percentage points: 0.30 versus
0.20 gives 10.0 pp. `n_persons` is the modeled represented population in the
row; it is the denominator of the modeled fraction. Missing or invalid survey
rates have `reference_status="immobility_unavailable"` and null reference and
gap values. The survey estimate is not a local measurement for each zone.
This comparison currently returns summary tables; plots are not supported.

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

## Usual workplaces in France and Switzerland

Compare where employed residents work using the final daily plans. By default,
the comparison selects complete local admin units whose modeled zones are all
inside the study area's inner zones. Halo-only and partial units are excluded.
Use `home_local_admin_unit_ids` to select complete units explicitly:

```python
workplaces = mobility.batch(
    comparison=mobility.outputs.usual_workplace_comparison(day_trips),
).compute()["comparison"]
# Optional selection: mobility.outputs.usual_workplace_comparison(day_trips, home_local_admin_unit_ids=["fr-87085", "ch-1"])
print(workplaces["pairs"])
print(workplaces["coverage"])
```

Each weighted plan contributes its longest work stop, with the earliest step
breaking ties. The result assumes workers with a work stop represent all
employed residents; it is not a persistent workplace assignment. Counts are
scaled separately for each replication before averaging.

The result has the same `pairs`, `per_replication`, and `coverage` columns for
French, Swiss, and mixed selections, including when a table has no rows.
`country` identifies the home country. `count_basis` is `employed_residents`
for France and `domestic_reference` for Switzerland. The `reference` dictionary
has an `fr` and/or `ch` entry for the selected countries.

For France, the estimate applies the work-plan distribution to INSEE's 2019
employed-resident count and compares it with MOBPRO 2019. Paris, Lyon and
Marseille require the whole city or all its arrondissements. A cutout or a
visibly partial explicit selection is rejected. French job opportunities use
related census data, so the comparison is not fully independent. You can also
prepare the reference without a trip run:

```python
reference = mobility.batch(
    workplaces=mobility.outputs.asset(mobility.FrenchUsualWorkplaces(["fr-87085"])),
).compute()["workplaces"]
```

For Switzerland, model shares use known Swiss work destinations and are scaled
to the published BFS 2020 domestic total when available. Small source counts
are suppressed and pooled into other municipalities or other cantons; the
comparison groups model destinations to the same published categories. A
suppressed value is not zero. Numeric reference counts and model shares remain
visible when a suppressed pool makes the total unavailable. Swiss foreign work,
unmatched Swiss destinations and unknown zones are reported separately.

Check `coverage` before interpreting `pairs`: gaps are unavailable when the
necessary reference or model coverage is missing. For 600 French employed
residents, model shares of 70% within the commune and 30% elsewhere produce
estimates of 420 and 180 people. Existing work flows and daily OD flows remain
available for their separate uses.

## Study destinations in France

Compare final daily study stops with usual study destinations of French residents:

```python
studies = mobility.batch(
    comparison=mobility.outputs.study_destination_comparison(
        day_trips, home_local_admin_unit_ids=["fr-87085"]
    ),
).compute()["comparison"]
print(studies["pairs"])
print(studies["coverage"])
```

Omit `home_local_admin_unit_ids` to use complete French communes in the inner
zones. Explicit selections must also be complete; cutouts are rejected. The
comparison selects each weighted plan's longest study stop, breaking ties by
the earliest step. It includes destinations in the home commune and outside it.
`pairs` gives shares by home and destination, averaged over replications, and
`gap_pp` gives the difference in percentage points. For example, 70% of modeled
study-stop weight and 60% of reference weight in the home commune give +10
percentage points. `per_replication` retains each replication.

The model denominator is weighted residents with a study stop on the simulated
day. The reference denominator is weighted enrolled residents in INSEE MOBSCO
2020. The comparison assumes modeled visitors represent their usual destination
distribution. The two populations are not matched by age, school type, or
attendance on a particular day: the simulation does not retain those attributes
in its study destinations. No counts are scaled between these populations.
MOBSCO's age categories are not school types. Study opportunities and flows use
related data, so the comparison is not fully independent. See the [INSEE MOBSCO
2020 variable definitions](https://www.insee.fr/fr/statistiques/fichier/7637665/contenu_RP2020_mobsco.pdf).

Check `coverage` for missing homes, no study distribution, and unresolved model
or reference destinations. `excluded_homes` reports modeled weight with unknown
homes or homes outside the selection. A gap is unavailable if the relevant
model or reference destinations are incomplete. A missing reference is not zero;
model shares remain visible when the reference is missing. `destination_in_model`
identifies destinations represented by the transport zones. For destinations
outside those zones, the published reference share remains visible but the model
share and gap are unavailable. `reference_outside_model` in `coverage` gives
the reference weight in those destinations. A represented destination with no
modeled visits can have a model share of zero.

## Combine comparison results

Use named comparison declarations to review several fit components in one batch:

```python
fit = mobility.batch(
    summary=mobility.outputs.fit_summary({
        "mode_share": mobility.outputs.trip_count(
            day_trips, by_variable="mode", normalize_by="metric_total",
            compare_with="survey",
        ),
        "scenario_distance": mobility.outputs.travel_distance(
            day_trips, by_variable="mode", compare_with=mobility.Scenario(name="default"),
        ),
    }),
).compute()["summary"]
print(fit)
```

Each row keeps the comparison's scenario, step, and grouping columns, alongside
`component`, `metric`, `model_value`, `reference_value`, `difference`, units,
`source_role`, and `available`. Share differences use percentage points. For
example, a modeled share of 0.7 and a reference share of 0.6 give a difference
of 10 percentage points. A survey's `coverage` is the fraction of represented
people with a survey match in that comparison's scope. It does not measure
whether the survey is representative or whether immobility estimates exist.
Scenario baselines do not have that survey coverage measure, so it is null.
Survey source details and reference status are retained when available. Survey
inputs are not independent validation data. No overall score or weights are
computed. All declarations must use the same model and be summary tables for
trip count, travel distance, or travel time with `compare_with="survey"` or an
enabled `Scenario`. Missing or unavailable reference values stay unavailable.
