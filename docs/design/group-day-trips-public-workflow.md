# One workflow for group day-trip results

Status: proposed. This replaces the public workflow proposed in
`batched-result-plots.md`; neither this document nor that earlier document is
a claim that the design is implemented. The implementation target is PR #432
(`feature/integrate-simulation`), including its shared scenario runner.

## Goal and current code

Keep the original Mobility pattern: configure a result and call `get()`.
`PopulationGroupDayTrips` defines the population, model, full joint scenario
and sensitivity cohort, and outputs to calculate. Output declarations are
lightweight; `get()` plans them together. Users should not need a separate
experiment, run, result view or batch object for normal or detailed work.

The current implementation divides this responsibility among
`PopulationGroupDayTrips`, `GroupDayTripsExperiment`, `GroupDayTripsResults`,
`Run`, scoped metric/table helpers and `SimulationRunner`. Experiment and
result views each select parts of the scope. There is also a separate direct
run analysis API and a sensitivity analysis path. The current uncommitted plot
change in this worktree makes plots deferred, but still uses that public
`results().get_all()` structure. It is an intermediate implementation, not
the target design.

This is a refactor of ownership and execution, not a request for a facade
that simply calls all the old public objects underneath. Simplify the
implementation where responsibilities are duplicated; keep algorithms and
internal state that remain necessary for efficient, reproducible simulation.

## User workflow

The following is target syntax, not the current API:

```python
import mobility
from mobility.group_day_trips import outputs

day_trips = mobility.PopulationGroupDayTrips(
    population=population,
    modes=[car, walk, bicycle],
    activities=activities,
    surveys=[survey],
    outputs={
        "trips_by_mode": outputs.trip_count(by_variable="mode"),
        "plan_steps": outputs.plan_steps(),
        "od_flow_plot": outputs.trip_count(
            by_zone=["origin_zone", "destination_zone"],
            output="plot",
        ),
    },
)

plan = day_trips.explain()  # Optional: does not simulate or render.
results = day_trips.get()
trips = results["trips_by_mode"]
```

`outputs` is a dictionary of user-chosen unique names to declarations. Its
functions belong to the group-day-trips public namespace, not to a generic
global result namespace. Add the import path deliberately; the current package
is `mobility.trips.group_day_trips`, so `mobility.group_day_trips` is a new
public export, not an already existing module. Output declarations describe
inputs, grouping, filters, selected steps and presentation. They do not run
the simulation. They need no user-facing `.get()` and cannot belong to another
model until bound to this constructor.

The object has one fixed configuration: weekday by default, the default
scenario when none is provided, and the seeds specified by the run parameters
(one seed by default). Keep activities explicit; default activities have not
been designed. Keep `GroupDayTripsRunParameters` as the one source of seeds
and replication count rather than adding a second competing top-level seed
setting. `get()` returns a named dictionary; `explain()` examines exactly the
same configuration. Validate malformed declarations, unsupported combinations
and selected step ranges before advancing the simulation. Define the behavior
of an empty output dictionary explicitly: return `{}` with no simulation.

`scenarios` defines the exact joint cohort, not a manifest plus a separate
selection argument. Accept scenario objects with names and metadata; omitting
the argument means one default scenario. Do not silently add an unrequested
default scenario to an explicit list. A scenario-reference comparison needs
its reference in that same cohort and must fail clearly otherwise. Preserve
scenario titles and reference metadata. Define the input validation change
explicitly: scenario-specific values for unselected names can remain in shared
mode/activity inputs, but are inactive in this calculation; warn about them
with their paths so a typo is not silent. Validate selected scenario names,
duplicates and reference metadata, and do not resolve missing values by
accident. Grand Genève currently declares five scenarios and selects two later;
its migration must pass only the intended two without requiring copies of its
scenario-aware inputs.

An output can filter the returned scenarios or sensitivity cases, but those
filters and plot display settings never alter the cohort. Different output
sets or aliases with the same model and cohort are the same simulation, even
if their metric caches and transient results differ. An output that only needs
initial demand groups may still avoid advancing the behavior simulation.

## Joint simulation and sensitivity

For each configured seed, simulate the Cartesian product of the selected
scenarios and automatically detected sensitivity cases as one cohort. Each
scenario/case gets its own inputs and behavioral state; candidate search is
shared as implemented by the coordinated runner. The same seed is used across
members of a replication for paired comparisons, and replications are
independent. Cohort membership can change available plans and results; it is a
model input, not a performance detail. Request filtering, cached outputs and
presentation choices must never remove cohort members from the shared search.

No `SensitivityValue` means one base case. When model inputs contain such
values, include the base and their declared cases automatically, regardless
of whether any requested output displays sensitivity. Preserve current
one-parameter-at-a-time behavior, not a Cartesian product of parameter
variations. The same explicitly named sensitivity across multiple parameters
means they vary together, with compatible variation definitions. Validate
conflicts. Preserve semantics for values nested under scenario, step and
population-segment rules, including a variation only present in some
scenarios: cases that do not apply must resolve to that scenario's base value,
and the resulting repeated/no-op cases must remain identifiable. Document and
test that automatic sensitivity can increase work even when plots hide it.

Make `SensitivityValue.name` optional. Derive a stable, unambiguous logical
parameter path (for example `car.generalized_cost.cost_constant`) from its
usage in model inputs, without object IDs, memory addresses, unordered set
iteration or unstable list positions. Separate the internal identifier from a
human-readable label. Unnamed values at distinct logical paths are independent;
same-name values explicitly opt into linked variations, preserving current
behavior. An optional label changes presentation, not matching or simulation
identity. Document deterministic handling of a value reused at multiple paths:
reject ambiguous unnamed reuse with an actionable error asking for an explicit
name rather than silently linking or varying an arbitrary location. Ensure
scenario/step alternatives at the same logical parameter path can represent a
single parameter, and reject incompatible variation definitions. Preserve
explicit existing names and their grouping semantics. Do not mutate frozen
input values or rely on setting global resolution state.

Case IDs, ordering, seed mapping, underlying values, and the full cohort must
be stable across processes and checkpoint resume. Previous case identifiers
and cache identities do not need to be preserved by this migration. Bump the
versions of the affected run, checkpoint and downstream result assets, and
audit upstream sensitivity-dependent assets so their old cached values cannot
be reused. Never reuse an old checkpoint for a semantically different case or
cohort. Generated display
labels do not affect calculation cache identity. `explain()` shows generated
IDs, labels, case values, every scenario/case combination, seeds, the total
member count and the cache/checkpoint plan without executing the model.

## Outputs, comparisons and plots

Make tables and plots requests in the same batch. Resolve each equivalent
metric table once, then render plots; styling and `show_sensitivity` do not
alter the metric or model cache key. Output aliases are not model identity.
Keep the current demand-driven runner's live reductions, projections, cache
checks, fallback behavior, transient lifetimes, and raw-table ownership. A
`ResultTable` remains valid until closed or no longer referenced; `.collect()`
and `.save()` preserve their existing meanings. Clean up batch-owned tables
on failure, including a failed renderer, and do not return partial results.

Raw tables carry scenario, sensitivity case and replication scope. Metric
tables carry scenario and sensitivity case, with replication aggregation and
uncertainty clearly documented. Preserve a means to request or compute
per-replication values for paired comparisons: uncertainty of a difference
cannot be reconstructed from separately averaged results. A scenario gap is
paired within the same case and seed; a sensitivity gap is paired within the
same scenario and seed. Never assume a scenario-gap sensitivity result can be
reconstructed from summary standard deviations. Comparisons must retain
population weighting, normalization and external reference semantics.

For plot requests, `show_sensitivity=False` shows the base case of each
scenario; `True` displays each scenario/case combination distinctly, including
base. Filtering displayed scenarios or cases happens after the cohort has been
set. Use readable labels such as `Carbon tax · Car · cost constant −20%`;
preserve unambiguous IDs and disambiguate colliding labels. Do not silently
overwrite, aggregate or drop cases. Where a chart or map cannot yet show a
combination correctly, reject it with a helpful error until supported. Maps,
flow plots, iteration charts, activity distributions, time series, survey
references, opportunity occupation and sensitivity tornado plots all require
explicit review; do not assume the general metric plot implementation covers
them. In particular, current general bar plots key only on scenario and
dimension, and activity-time survey reference rows are marked `base`.

## Remove duplicated layers, retain behavior

- Make `PopulationGroupDayTrips` the one public owner of the fixed scope,
  output declarations, `get()` and `explain()`. Move cohort construction and
  validation to that owner or a small private execution component. Eliminate
  `GroupDayTripsExperiment` and `GroupDayTripsResults` as public workflow
  layers; do not retain them solely to forward to another wrapper. Replace
  duplicated scope selection and result view bookkeeping with one immutable
  snapshot. Private per-member run and coordinator structures can remain where
  necessary for state, lane and checkpoint management.
- Collapse the public metrics/tables/diagnostics namespaces into the single
  group-day-trips output namespace. Replace forwarding-only classes and the
  `diagnostics.step_metrics` alias with ordinary declarations. Keep shared
  calculations, typed requests, reducers and `Metric`/`ScopedRunTable`-like
  asset mechanisms only where they actually provide planning, caching or
  lifecycle behavior. Avoid creating a parallel scheduler or a second asset
  graph. Consolidate request validation and plot rendering dependencies rather
  than adding a layer that delegates back into the old public API.
- Remove the public `run()`, `experiment()`, `results()`, `get_all()` and
  per-request `.get()` entry points for group day trips after their supported
  capabilities have equivalents. Keep one public execution route. Inventory
  and migrate raw plans/steps/costs, diagnostics and transitions, model
  parameters, scenario comparisons, sensitivity tables/tornado plots, survey
  comparisons, and direct-run reports before deleting code. If an existing
  capability has no equivalent, specify and implement one rather than silently
  dropping it. Report any deliberately deferred feature explicitly.
- Audit `RunResults`, `RunMetrics`, transitions and diagnostics for genuinely
  duplicated calculations versus capabilities used by other code. Move shared
  computations to one internal implementation; remove dead direct-run
  plumbing after callers are migrated. Avoid a wholesale rewrite of transport
  modelling algorithms solely to reduce line count. Keep checkpoints/resume
  and project cache inspection/cleanup available; define `remove()` narrowly
  for this configured cohort and avoid deleting unrelated cohorts. Preserve
  explicit full-state debugging only as an internal diagnostic, not as a
  competing public execution workflow.
- The current `SensitivityResult` computes sensitivity comparisons and tornado
  plots through a separate path. Reuse its proven pairing and labeling logic
  as appropriate, but replace separate simulation dispatch with the joint
  cohort. Preserve a way to request the existing sensitivity gap and tornado
  capabilities, including their documented restrictions, as ordinary output
  requests. Do not require collecting large raw tables just to compute them.

This is a breaking public API proposal. No automatic claim of backward
compatibility: provide an explicit migration guide from old examples and
decide release timing with maintainers. Avoid leaving both old and new public
paths as permanent first-class workflows. Preserve unrelated public APIs such
as `IndividualYearTrips` and `Scenarios` uses outside this calculation.

## Documentation and rollout

Update `examples/quickstart-fr.py`, `examples/quickstart-fr-ci.py`, the complete
example and explanations in `docs/source/quickstart.md`, and the quickstart
drift guard together. The user quickstart includes a table, raw plan steps and
a plot in the same `.get()`; the CI example should exercise the same output
types where its test environment supports rendering. Keep its smaller sample
and environment setup. Explain the raw table's temporary lifetime and how to
collect or save it.

Rewrite `results.md`, `scenarios.md`, `workflow.md`, `api_reference.md`,
`run_parameters.md`, `model_checks.md`, and the documentation index where they
show the old flow; audit other docs and examples for affected calls. Include a
small two-scenario sensitivity example, expected scenario/case labels, seed
pairing, full cohort sharing, automatic sensitivity cost, display filtering,
one-at-a-time variations, and an example of a scenario comparison. Explicitly
distinguish scenario sensitivity from sensitivity of a scenario gap. Keep
parameter reports, cache management and checkpoint examples accurate.

Rewrite a representative Grand Genève result block against the target UX as a
review fixture: five defined project scenarios, a selected two-scenario
cohort, scenario-specific parameters, a sensitivity on multiple modes, one
seed, a trip-count metric and adaptive-search diagnostics. Ensure it selects
exactly the intended cohort and does not run other configured project
scenarios. This is a design/behavior check, not a requirement to execute the
large Grand Genève study during development.

## Validation and acceptance

Run relevant unit tests first using `pixi run python -m pytest --local
--use-truststore` with explicit paths, followed by selected integration tests.
Do not treat tests of renamed forwarding methods as evidence of correct model
behavior. Update existing tests and add focused behavioral coverage for:

1. A single `get()` plans a mixed plot, metric and raw-table batch once;
   equivalent metric/plot calculations share work and plot styles do not
   change metric cache identity. Declaration and `explain()` do not execute.
2. Exact scenario × sensitivity × seed cohort; no sensitivities; one-at-a-time
   variations; linked explicit names; generated names, nested values, reused
   objects, labels and collision errors; stable identities across processes.
3. Multiple scenarios, cases and seeds remain distinguishable in every
   supported table, diagnostic, reference and plot. Check actual plotted
   values and labels, not just figure type. Unsupported combinations fail
   clearly. Plot filtering never changes simulation or checkpoint identity.
4. Scenario and sensitivity gaps use the correct base and paired seeds;
   retain values needed for a scenario-gap sensitivity calculation. Cover
   survey references for all cases and population-weighted results.
5. Cache identity includes full cohort, input file versions and seed mapping;
   output alias, styling and filtering do not change simulation state identity.
   Compare repeated runs, shared versus separate cohorts, valid cache hits,
   and checkpoint/resume including RNG state and reordered configuration.
6. Raw-table cleanup and lifetime, renderer failure, initial-state-only
   outputs, partial cache hits, external input invalidation and cleanup of the
   intended cohort. Preserve coverage for diagnostics and direct-run features.
7. Quickstart user script, CI script and docs stay aligned; test a small joint
   two-scenario sensitivity workflow end to end. Run targeted integration
   coverage for results, cohort reproducibility and checkpoint resume when
   dependencies are available. Do not run expensive regional simulations or
   large downloads unless needed.

Success means a reviewer can trace one public workflow into one execution
planner, with less duplicated scope/API machinery and no lost supported
modelling behavior. Compare code removed and remaining paths against PR #432;
line count alone is not a correctness or design criterion.
