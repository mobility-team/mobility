# Migrate direct-run analyses to configured outputs

Status: configured output migration implemented; review fixes passed focused validation. This specification builds on `group-day-trips-public-workflow.md`; the checklist records the evidence and remaining integration verification gaps.

## Goal

Expose the capabilities of `Run.results()` through declarations on `PopulationGroupDayTrips(outputs=...)`. Resolve them together with `get()` and describe their work with `explain()`. Keep the existing numerical and diagnostic capabilities while removing the need for callers and internal analysis code to construct an individual-run results view.

A declaration is lightweight. Each named result is requested before execution. Table and plot requests participate in the same pooled execution, step selection, cleanup, and cache policy as existing outputs.

## Current implementation

- `Run.results()`, `RunResults`, and `RunMetrics` have been removed. Diagnostics, transitions and analyses use configured outputs; general-purpose map rendering and city-label selection live in the report helpers.
- The configured API has declarations for trip count, travel distance, travel time, cost, emissions, raw tables, immobility, trip count by demand group, activity duration, activity time series, and opportunity occupation.
- `Run._resolve_run_tables` builds `ScopedRunTable` requests from explicit run contexts for the internal table API. The former direct-analysis batching helpers have been removed; configured requests execute together through `SimulationRunner`.
- `ScopedRunTable` accepts explicit run contexts or a configured result scope. Output assets are scoped by scenario, sensitivity case, day type and replication. Some internal consumers collect them and remove those columns.
- `PopulationGroupDayTrips` uses `_GroupDayTripsScope` for configured request planning and execution; the temporary `GroupDayTripsResults` adapter has been removed. Moving direct-run features alone does not remove those responsibilities.
- Focused unit fixtures cover the migrated calculations and configured planning. Long integration tests have not been run, at the user's request.

## Capability inventory

| Direct-run capability | Proposed configured output | Status to verify |
| --- | --- | --- |
| `aggregate`, `travel_indicators_by` | Existing trip-count, travel-time and travel-distance outputs, including `reference="external"` and normalization | Compare survey weighting, bins, units, columns, grouping and multi-metric presentation |
| `activity_duration_distribution`, `activity_time_series`, `plot_activity_time_series`, `immobility`, `opportunity_occupation`, `trip_count_by_demand_group` | Existing declarations with table or plot options | Compare all filters, defaults, survey references, bins, normalization, labels and output schemas |
| `metric_per_person`, distance, GHG, time and cost aliases | Existing quantity outputs with `normalize_by="person_count"`, zone/demand-group options and scenario reference | Compare demand-group granularity, totals, units, reference alignment and plot behavior |
| Modal-share evolution, modal-share and trip-count deltas, maps by step, `plot_metric_by_step`, `plot_delta_by_step` and car-share convenience method | Existing `trip_count`, distance, time, cost and emissions outputs with `steps`, grouping and references where equivalent; extend options where needed | Compare share denominators, mode aggregation, zone filters, step alignment, absolute versus relative differences, `mean_utility`, paired replications, maps and plotting styles |
| `modal_share_delta_gifs_by_step` | Proposed `outputs.modal_share_delta_animation(...)` | Provide the frames and animated artifact; preserve mode selection, step ordering, map options and frame duration |
| `RunTransitions.state_waterfall` | Proposed `outputs.transition_waterfall(...)` | Preserve state-pair calculations, quantities, demand-group filters, top-N behavior and both returned tables and plot |
| `RunDiagnostics.loss()` | Proposed `outputs.calibration_loss(...)` | Inventory comparison, marginals, aggregate and history methods on `ModelLoss`, including group columns and epsilon |
| `RunDiagnostics.entropy()` | Proposed `outputs.trip_pattern_entropy(...)` | Inventory expected/observed distributions, comparison, summary and history on `ModelEntropy` |
| `RunDiagnostics.trip_count_loss()` | Proposed `outputs.trip_count_distribution(...)` | Inventory expected/observed distributions, comparison, summary and history on `ModelTripCountLoss`; retain survey immobility treatment |
| `RunDiagnostics.step_metrics()` | Existing `outputs.step_metrics(...)` | Compare selected steps and schemas |
| `car_traffic`, `travel_costs`, `routing`, `public_transport_network` | Proposed `outputs.car_traffic(...)`, `outputs.travel_costs(...)`, `outputs.routing(...)`, `outputs.public_transport_network(...)` | Capture each evaluator's arguments, dependencies, geospatial data and file side effects. Existing `outputs.costs()` is a raw table and does not by itself establish evaluator parity |
| `plot_map`, `plot_modal_share`, `plot_od_flows` | Existing metric plots where equivalent, otherwise extend plotting options | Compare geometry, flows, label selection, thresholds, outlier behavior and saved artifacts |
| `get_prominent_cities`, `mask_outliers`, `period` | Internal helpers used by the output implementations | Preserve their observable effects and provide an output only if the underlying data is itself a supported analysis |

This mapping is a review of entry points, not proof of parity. Preserve all behavior represented by direct-run methods, including nested methods on the diagnostic objects, before retiring them. Record the parity outcome for every method and option as implementation proceeds.

## Method and option parity checklist

The entries below track the migration. “Available” means a declaration exists;
calculation and option parity still require the verification in this document.

| Direct-run entry point | Configured path and remaining checks |
| --- | --- |
| `aggregate`, `travel_indicators_by` | Replaced by `travel_indicators`; the direct-run entry points have been removed. Focused comparisons cover country totals, missing modes, survey weighting, bins, zero-filled missing replications, shared plotting and SVG export. |
| `activity_duration_distribution`, `activity_time_series`, `plot_activity_time_series` | Replaced by configured table and plot declarations; the direct-run methods have been removed. Focused checks cover weighted durations, occupancy bins and residual home time, model and survey filtering, earlier steps, stacked and activity-panel plots, shared calculations, and explicit SVG exports. |
| `immobility`, `opportunity_occupation`, `trip_count_by_demand_group` | Replaced by configured declarations; direct-run methods have been removed. Focused checks cover survey comparisons, saved-step resident-zone lookup, unused opportunity stock, maps and outlier masking over the full zone domain. |
| `metric_per_person`, `distance_per_person`, `ghg_per_person`, `time_per_person`, `cost_per_person` | Replaced by `demand_group_metric` and `zone_map`; the direct-run methods have been removed. Focused tests cover group granularity, cost joins, scenario and independent-model comparisons, missing groups, pair statistics and map outlier masking. |
| `modal_share_evolution_by_step`, `modal_share_delta_evolution_by_step` | Replaced by `modal_share_evolution`; direct-run methods have been removed. It supports mode aggregation, step selection, scenario and independent-model references, and a selected sensitivity case within a scenario. Mode order, colors, labels, chart types and explicit exports are covered by focused checks. |
| `plot_metric_by_step`, `plot_delta_by_step` | Replaced by quantity outputs, `mean_utility` and `zone_map`; the direct-run methods have been removed. Focused fixtures cover weighted distance, unused zones, emissions and relative deltas, paired-zone statistics, inner-zone display and color limits. Global annotations use per-replication trip or population totals, including inner-zone origin and destination maps; non-modal metric-total maps do not define a single global value. |
| `modal_share_by_step`, `modal_share_delta_by_step`, `car_modal_share_delta_by_step` | Replaced by `zone_map` and trip-count/share declarations; the direct-run methods have been removed. The saved-step fixture checks mode shares and deltas, including a zone with no trips, and paired tests cover missing groups and global totals. |
| `modal_share_delta_gifs_by_step` | Replaced by `modal_share_delta_animation`; the direct-run GIF entry point has been removed. Focused checks cover in-memory frame encoding, phase labels, global deltas, inner-zone selection, public-transport aggregation, explicit exports and batched execution. |
| `plot_map`, `plot_modal_share`, `plot_od_flows` | `zone_map` replaces modal-share plots; `od_flows` replaces the direct flow plot and supports mode aggregation, row counts, within-zone filtering, top-N selection, style and custom labels. General-purpose choropleths use `TransportZoneMaps.metric`. The direct-run methods have been removed. |
| `state_waterfall` | Replaced by `transition_waterfall` summary, detail and plot views; the direct-run transition namespace and standalone display entry point have been removed. Focused checks cover shared calculation and dependencies, late-step baselines, missing intermediate capture, and zero totals when a captured step contains only stay-home transitions. Real pooled event capture and resume are not verified by the focused unit tests. |
| `loss.expected_marginals`, `observed_marginals`, `comparison`, `metric_losses`, `total_loss`, `marginal_losses`, `total_loss_for_group`, `summary`, `history` | `calibration_loss` exposes the views and accepts unscoped custom observations. A configured-output fixture compares every recomputed view with the calculation using equal and unequal survey weights; it separately verifies recorded history, grouping and planning-time validation. `history_row` remains internal. |
| `entropy.expected_distribution`, `observed_distribution`, `comparison`, `expected_entropy`, `observed_entropy`, `summary`, `history` | `trip_pattern_entropy` exposes the views and accepts unscoped custom observations. The same fixture compares every recomputed view under equal and unequal weights, checks step-specific results, and verifies recorded history and custom inputs. `history_row` remains internal. |
| `trip_count_loss.expected_distribution`, `observed_distribution`, `comparison`, `total_loss`, `summary`, `history` | `trip_count_distribution` exposes the views and accepts unscoped custom observations. The same fixture compares every recomputed view under equal and unequal weights, checks step selection, and verifies recorded history and survey immobility. `history_row` remains internal. |
| `step_metrics` | The existing declaration returns scoped raw records. A configured-output fixture compares a selected step and its loss against the recorded diagnostic history. |
| `car_traffic` | Configured geometry and optional GeoPackage output replace the direct-run wrapper. Focused fixtures cover selected-step congestion graphs, edge IDs and ratios, and incomplete edge geometry. Graph assets are resolved before sidecars are read. Real graph execution remains unverified. |
| `routing` | Configured geometry and optional GeoPackage output replace the direct-run wrapper. Focused tests cover normalized request identity, coordinate mapping in both projected and geographic CRSs, concurrent scratch isolation, failure cleanup and retry. Real R routing remains unverified. |
| `travel_costs` | Configured reference-comparison table and plot replace the direct-run wrapper. A same-fixture comparison covers real zone mapping, unmatched modes, coordinate reprojection and an SVG export. |
| `public_transport_network` | Configured geometry and optional GeoPackage output replace the direct-run wrapper. Focused checks cover graph sidecars, multi-replication exports and graph-only execution without advancing the simulation; real GTFS graph execution remains unverified. |
| `get_prominent_cities`, `mask_outliers`, `period`, graph construction helpers | City-label selection is available as `mobility.reports.prominent_cities`; maps expose outlier masking and step labels. Graph construction remains internal. |

The following inventory records the execution boundary for each family. Metric
calculations may use managed cache and temporary files. Export destinations are
written only when explicitly requested, after the batch has computed.

| Configured capability | Main inputs | Returned value and explicit side effects | Example |
| --- | --- | --- | --- |
| Trip and demand-group metrics, `immobility`, `travel_indicators` | Selected plan steps, demand groups, and costs or survey references when requested | Scoped metric tables or plots; supported plot exports require a destination | `trip_count(by_variable="mode", steps=1)` |
| Activity distributions and time series | Selected plan steps, optional resident-zone and survey data | Scoped distribution tables, figures, or explicitly exported plots | `activity_time_series(reference="external", output="plot")` |
| `opportunity_occupation` | Opportunity stock, selected plan steps, zones and demand groups for resident filtering | Scoped destination/activity table or map | `opportunity_occupation(steps=1, output="plot")` |
| Waterfall | Complete captured transitions, demand groups and zone labels | Scoped summary/detail tables or per-run figures; no implicit export | `transition_waterfall(quantity="utility", steps=[2])` |
| Calibration, entropy and trip-count diagnostics | Recorded step diagnostics for history; otherwise selected plans and survey-derived inputs as required by the view | Scoped tables; supplied observations may replace modeled plan steps | `calibration_loss(view="comparison", group_columns=["mode"])` |
| `zone_map`, `modal_share_evolution`, `modal_share_delta_animation` | Selected trip/utility metrics, zones and optional paired reference model | Scoped figures, tables or GIF bytes; explicit destinations publish images | `zone_map(metric="modal_share", mode="car", steps="all")` |
| `od_flows` | Selected plan steps and mode-specific trip counts; optional custom map labels | Scoped flow table or map; optional explicit plot export | `od_flows(mode="public_transport", output="plot")` |
| `routing`, `public_transport_network` | Route inputs and graph/zones for routing; transit graph for network geometry | Scoped GeoDataFrames without simulation steps, or explicit GeoPackage exports; routing uses managed request-local scratch | `routing(routes, destination="routes.gpkg")` |
| `car_traffic`, `travel_costs` | Selected step costs and road graphs for traffic; selected costs and supplied reference routes for cost comparison | Scoped geometry, comparison tables or plots; explicit GeoPackage or plot exports | `car_traffic(steps=1)` |

`_GroupDayTripsScope` remains the internal planning/execution context used by
`PopulationGroupDayTrips`: it owns request validation, scoped builders,
execution and explanation. The temporary per-run adapters have been removed,
so these responsibilities no longer have a second implementation. `Run.table()`
uses explicit run contexts and remains covered independently.

## Proposed declaration contract

The existing output options remain the starting point. The following names and options describe the migration target and are subject to the parity audit.

```python
outputs.transition_waterfall(quantity="distance", steps="all", top_n=5,
                             demand_group_ids=None, view="summary")
outputs.calibration_loss(view="summary", steps="last", group_columns=None, epsilon=None)
outputs.trip_pattern_entropy(view="summary", steps="last", epsilon=None)
outputs.trip_count_distribution(view="comparison", steps="last", epsilon=None)
outputs.modal_share_delta_animation(reference=("scenario", "default"), modes=["car"],
                                    steps="all", by_zone="home_zone", duration_ms=500)
outputs.car_traffic(steps="last")
outputs.travel_costs(...)
outputs.routing(...)
outputs.public_transport_network(...)
```

- Specify each diagnostic `view` from the actual methods and schemas of the existing helper. A request returns a table, figure or explicitly documented artifact rather than an analysis object requiring further calls. Support expected, observed, comparison and history views wherever the current helper exposes them, following the diagnostic contract below.
- Expose waterfall summary, detail and plot as separate named views sharing one calculation. Preserve the current data columns and apply the waterfall contract below.
- Define the network evaluator signatures from their existing `get` methods before implementation. Preserve step, scenario and mode dependencies, geometry, CRS and data content. Make artifact creation and returned paths explicit in the declaration and `get()` result.
- Use existing `steps`, `scenarios`, `reference`, `output`, `show_sensitivity` and replication conventions where their meaning fits. Add options for parity gaps instead of silently changing calculations. Preserve existing defaults unless the new declaration documents a deliberate difference.
- Scope every per-run row or artifact by expanded scenario, sensitivity case, day type, replication and step when applicable. Define output shapes for multiple scenarios and replications: a table carries scope columns, while per-run files or figures need a documented keyed collection or one combined result. Survey-only references should not be unnecessarily recomputed per run.
- Apply the comparison and pairing contract below. Existing `per_replication` restrictions need extension where required for parity.
- A declaration must not display a browser window or write files. `explain()` must not execute the simulation, render figures or write files. `get()` may use managed temporary files and cache writes during calculation. Publishing files to user destinations requires an explicit export request and follows the routing and artifact contract below.
- Keep raw temporary `ResultTable` lifetime and cleanup behavior, cache semantics, and failure cleanup consistent with existing outputs. Validate unsupported combinations before starting expensive execution where practical.

## Waterfall contract

`outputs.transition_waterfall` defaults to `steps="all"` and offers `view="summary"`, `view="detail"` and `view="plot"`. All three views with identical calculation options depend on one shared waterfall calculation. Summary and detail retain the current `state_waterfall` output tables and quantity units. The plot is rendered from those same tables.

The baseline is always computed from the earliest complete captured transition step, which must be step 1 for a step-0 baseline. For utility it uses the weighted `utility_from` values from step 1. The existing zero baselines for other quantities remain. Calculate over the complete history first, then apply `steps` as a presentation filter to summary, detail and plot. Keep the step-0 baseline in every view, and use the full-history values as the starting point for any selected later step; never relabel the first selected step as step 0. Step selection must not alter top-N ranking for any retained step. Reject incomplete or missing required history with an actionable error identifying missing steps rather than presenting a later baseline as step 0.

`cache_step_events=True` is required. `explain()` reports the event-capture requirement and configured status before execution, and the request fails before the simulation starts if capture is disabled. A resume with missing captured steps must report the missing history and recovery action. The existing capture setting remains explicit; declaring a waterfall does not silently change simulation parameters.

## Diagnostic views and history

`view="history"` reads the persisted step diagnostics as recorded, filtered by `steps`; it does not recompute the diagnostic. Calibration-loss history retains the stored `total_loss`, which includes calibration loss plus trip-count loss, and the stored marginal columns. Entropy history returns persisted `observed_entropy`; trip-count history returns persisted `trip_count_loss`. Preserve existing history schemas and labels, adding scope columns. Do not equate history `total_loss` with recalculated calibration-only `total_loss`.

The expected/observed distributions or marginals, comparison, loss and summary views recompute the corresponding diagnostic from the requested selected steps and the survey reference. They do not read persisted history as their value. `epsilon` applies only to recomputed views, defaulting to `1e-9` for calibration and trip-count loss and `1e-12` for entropy. `group_columns` is accepted only for calibration comparison and metric-loss views that support it. Use `None` as the declaration default for options whose absence must be distinguished from an explicit value; reject `epsilon` or `group_columns` for history instead of silently ignoring them. Specify and validate supported views per diagnostic during implementation. Where a legacy computation cannot reconstruct a selected step, report the missing required inputs rather than substituting final-step data.

## Comparison and pairing contract

A scenario reference identifies an expanded scenario within the configured model and, by default, the same sensitivity case. The three-part selector `("scenario", name, case)` instead selects an explicit case and can compare cases within one scenario. Comparisons also support an independently configured `PopulationGroupDayTrips` reference through an explicit model reference in the declaration, including an explicit scenario and sensitivity selection. Reference model construction and declaration remain lazy; `explain()` includes both models' dependencies, and `get()` resolves both without merging their pooled runs. Validate compatible day type, zone identifiers and requested steps, and preserve each model's independent inputs and identity. Scope and lifetime rules for reference outputs must remain explicit.

Compare the same numbered step on each side. Missing requested steps are errors; do not silently substitute the last available step. For paired-replication analyses, match by replication index by default, require both sides to contain every selected index, and permit explicit one-to-one replication pairs for independently configured models. Pairing is explicit and reproducible; do not infer pairing from seed equality. Support an unpaired single-run comparison separately. Define sensitivity selection and references explicitly for each selected scenario; a missing reference is an error.

Focused configured-output tests check incompatible day types, zone domains,
configured step ranges and replication pairs. A pooled run stops at the last
requested numbered step when final results and full event capture are not needed;
otherwise it completes the configured steps or raises.

For the legacy zone-delta calculation, start from the current run's transport-zone domain, left-join the current and reference values, and fill absent values with zero before computing each pair's delta. Then aggregate each zone across pairs using the mean current value, mean reference value, mean delta, sample standard deviation of deltas with null standard deviation filled to zero, and count of contributing pair IDs. Grouped national and origin–destination comparisons likewise retain each selected pair when a group is absent from both sides of that pair. Preserve the legacy calculation of global deltas separately. Retain the current relative-delta rules and modal-share restrictions. Establish equivalent missing-mode treatment from the existing mode aggregation and assert it in parity fixtures rather than assuming that a zero and an unavailable mode are interchangeable in every analysis.

## Routing and artifact contract

Routing request identity includes the graph and its input identity, normalized route input content, relevant mode and routing options, and versioned calculation semantics. Different route queries against the same graph must not share mutable scratch paths. Allocate request-local managed scratch for the R path-pair output and any intermediate GeoPackage; pass the actual graph cache path as input only. Same-request retries and concurrent distinct requests must not overwrite one another. Managed scratch is cleaned on success, failure and cancellation; cache writes use the existing resolver's safe cache publication behavior.

Separate managed scratch and internal cache writes from exports. User exports require an explicit destination. Stage each requested export in a unique temporary path on the destination filesystem, and publish only after every output in the batch has computed and all staged artifacts are ready. If calculation or staging fails, remove the batch's staged exports and leave existing destination files untouched. If publishing multiple files fails partway, restore any replaced files and remove newly published files from this batch; report any rollback failure with affected paths. Never overwrite an existing destination implicitly; require an explicit overwrite option. Document result paths and ownership. `explain()` reports the requested export, scratch and cache needs without writing files.

## Execution design

Add missing analyses as requests that declare their underlying run assets, required steps and survey or network inputs. Reuse existing calculation functions where possible, but accept explicit data and run context instead of requiring a `RunResults` object. Batch requests across all relevant runs through `SimulationRunner`, including paired comparisons and selected steps. Do not materialize intermediate tables more often than needed or start a separate pooled execution per result.

Refactor the request-building boundary so internal consumers can construct a `ScopedRunTable` or equivalent from explicit `ResultRun` contexts and a validated step selection. The configured-output scope can supply the same inputs. Keep resource ownership, iteration validation, request identities and release behavior intact. Once all internal callers use that boundary, remove `_result_scope` and the temporary `GroupDayTripsResults` adapters.

Only then reassess `_GroupDayTripsScope`. Its run-context selection, request validation, builders, execution and explanation are used by the configured API. Move or compose those responsibilities without duplicating them, and preserve the behavior of direct `Run.table()` and other internal callers until their dependencies are accounted for. The implementation may retain a small result context even if the inheritance disappears.

## Implementation and verification

1. Migrate the waterfall end to end using the contracts above. Then produce a method-and-option parity checklist from the direct-run methods, nested diagnostics and network evaluators. Record existing equivalents, missing behavior, inputs, outputs, side effects and examples.
2. Add missing request types and declaration options by capability family. Keep calculations testable without `RunResults`. Update documentation with concrete examples and result schemas.
3. Compare old and new results on the same fixtures, including numeric tolerances, bins, units, weights, step selection, missing data, reference alignment, figure content and geospatial attributes. Cover a default and a non-default scenario, a sensitivity case, multiple replications and multiple selected steps.
4. Verify waterfall summary, detail and plot share one waterfall calculation and one transition-capture dependency, and that `explain()` reports the same dependencies that `get()` uses. Verify a graph-only export does not advance the simulation. Verify related runs and mixed tables, metrics, plots and diagnostics share underlying work, not just a single runner invocation. Test missing waterfall history, filtered late steps and utility baseline; persisted versus recalculated diagnostics and unsupported history options; independent-model references and paired deltas with a missing zone or mode, including counts and standard deviation; concurrent distinct routes on one graph, retry, and cleanup or rollback after a later batch output fails. Verify cache reuse, checkpoint behavior, temporary file cleanup and failure paths. Exercise `explain()` independently from `get()`.
5. Migrate internal metric and diagnostic consumers, including direct table, pooled comparison and diagnostic-step batches. Remove temporary result scopes only after the replacement covers their use cases.
6. Remove `Run.results()`, `RunResults`, legacy analysis entry points and `GroupDayTripsResults` only after their callers and covered capabilities have replacements. Retain any still-used computation as internal code. Update tests and documentation to exercise the configured workflow.

Acceptance requires a completed parity checklist, tests through normal `PopulationGroupDayTrips` entry points for every migrated capability, and evidence that pooled execution still batches related work. Run focused unit tests and lightweight smoke checks. Long integration tests are excluded at the user's request, and that verification gap must be reported.

## Decisions

- Explicit replication pairs schedule only the selected lanes; each lane still
  runs its complete scenario cohort. If compared models have different lengths,
  `steps="last"` reads the same numbered-step inputs on both sides.
- Independent references use `("model", reference_model, scenario, case)`;
  `replication_pairs` contains explicit `(current, reference)` integer pairs.
  The model is a live Python object in the declaration, while calculation
  identities are based on its resolved dependencies, selected scope and pairs.
- Network outputs return scoped GeoDataFrames or explicit GeoPackage paths;
  multiple scopes return dictionaries. Animations return GIF bytes keyed by
  scenario, sensitivity case, day type and mode, or explicit GIF paths.
- Graph-only routing and transit geometry use the scenario's resolved first-step
  graph. Traffic geometry uses the graph resolved for each selected step.
- Step diagnostic recording is opt-in via `record_step_metrics`; history outputs
  also record diagnostics as they run. If records are missing, a later history
  request may recompute steps, starting from a valid checkpoint when possible.
- Diagnostic observations can be supplied as an unscoped Polars DataFrame or
  asset. Plots return figures unless an explicit destination requests export;
  cross-model comparisons are declarations using the reference selector above.
