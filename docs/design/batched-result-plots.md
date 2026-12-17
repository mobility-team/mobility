# Batch tables and plots in result requests

This earlier proposal is superseded by `group-day-trips-public-workflow.md`.

Status: proposed. This document describes a public API change; it is not yet
implemented.

## Problem

The main results API asks users to declare outputs and resolve them together
with `results.get_all(...)`. The runner can then share simulation work across
outputs, steps and scenarios. Tables and plots currently behave differently:

- `output="table"` returns a deferred metric request. Its `.get()` delegates
  to `get_all()` for that one request.
- `output="plot"` calls the metric's `.get()` immediately and returns a
  figure. It cannot be passed to `get_all()` or `explain()` as a request.
- The general metric path, activity duration distribution, activity time
  series and opportunity occupation each render plots immediately.
- `get_all()` and `explain()` accept metrics and scoped raw tables; the
  runner plans and deduplicates their underlying assets. Metric tables are
  cached, while raw tables have managed temporary storage.

The quickstart also obtains raw plan steps through a separate `run.table()`
call. This hides the batching used by the Grand Genève workflow and can make
additional requests require additional simulation work. A cached metric may
avoid later work, but users cannot assume that every raw intermediate is kept.

## Proposed user contract

Every supported metric `output`, including `"plot"`, returns a deferred
request. `get_all()` resolves named requests together and returns the actual
table or figure under each name. Defining requests does not run the simulation
or render a figure. The default output remains `"table"`.

```python
results = population_trips.results("weekday")
outputs = results.get_all(
    trips=results.metrics.trip_count(by_variable="mode", output="table"),
    trips_plot=results.metrics.trip_count(by_variable="mode", output="plot"),
    plan_steps=results.tables.plan_steps(steps="last"),
)
trip_counts = outputs["trips"]
trip_counts_plot = outputs["trips_plot"]
plan_steps = outputs["plan_steps"]
```

Omitting `scenarios` selects the default scenario; selecting multiple
scenarios remains explicit. The existing metric table type, figure type,
raw-table ownership, metric semantics and plot appearance remain unchanged.
Plot requests offer `.get()` as a convenience for interactive use; it calls
the same `get_all()` path with one request. `get_all()` remains the documented
default, since only requests submitted together can share their planned work.

This changes existing `output="plot"` calls: they return a request instead of
a figure. Migrate callers to `results.get_all(plot=request)["plot"]` or, for
one-off use, `request.get()`. Update examples, documentation and tests in the
same change. Do not silently run a request merely because it is displayed or
accessed: that would make execution and batching unpredictable. A deprecation
period cannot preserve both immediate figures and deferred requests under the
same call signature; treat this as a deliberate breaking change and document it
in release notes.

## Planning and execution

Introduce a small plot request containing the underlying metric request, its
result scope, the renderer and its presentation options. It must not be a
persisted simulation asset. `get_all()` validates its scope just as it does
for other requests, expands plot requests to their underlying metrics, and
passes the combined metrics and raw tables to the existing runner once. After
successful resolution, render each requested figure from the corresponding
metric table and return named outputs in the caller's order. No nested
`metric.get()` or second simulation runner is used for rendering.

Deduplicate metric requests by existing asset identity, including when a table
and one or more plots request the same metric. Presentation options such as
width, labels and flow thresholds do not change metric identity or invalidate
its cache; different plot options produce different figures from the same
metric data. Preserve existing reference, scenario, replication, grouping and
step semantics. Map plots may need zone geometry as well as a metric table;
resolve those inputs only when rendering, without starting another simulation.
Do not cache rendered figures in this change.

`explain()` accepts the same plot requests without executing or rendering them.
For each named plot it identifies the output as a plot, describes the
underlying metric, steps, dependencies and metric cache status, and indicates
that rendering follows metric resolution. Equivalent table and plot requests
must be described as sharing the metric work. It must continue to describe the
full experiment cohort, even if an output filters scenarios.

Validate request ownership, output names and statically knowable unsupported
plot combinations before simulation starts, in both `get_all()` and `explain()`.
Keep data-dependent validation at rendering time where necessary. Preserve
existing differences between plot types, including multi-step support for
general metrics and the single-step restriction for activity distribution and
time-series plots. If rendering fails after execution, propagate the error and
release transient resources, including raw table handles created for the batch;
valid metric caches may remain. Do not return a partial output dictionary.

## Implementation and verification

1. Add the deferred plot request and adapt all four plotting paths. Separate
   plot rendering from metric resolution without changing their calculations.
2. Expand and validate requests in `get_all()` and `explain()`; keep the
   runner focused on metrics and tables and reuse its asset deduplication.
3. Update the quickstart, its CI counterpart and the matching documentation to
   request tables and a plot in one batch. Keep a direct run example in the
   documentation only where inspecting a single run is the purpose.
4. Update existing plot callers and tests for the changed return contract.

Use focused unit tests to establish that declaration and `explain()` do not
execute or render; a mixed table/plot/raw-table batch executes the runner once;
equivalent metric requests compute once; and plots with different display
options reuse metric data. Cover cached and uncached metrics, multiple scenarios
and replications, maps, references and the three specialized plot paths. Check
invalid scope and unsupported arguments fail before execution when possible,
and test cleanup after a renderer failure. Existing figure assertions should
continue to check visual data and options after resolving the request. Run the
relevant results API unit tests first, then the relevant integration and
quickstart checks with the project's Pixi test command.
