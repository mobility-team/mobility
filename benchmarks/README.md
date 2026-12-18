# Run the French study benchmarks

Use these cases to compare Mobility revisions on the same inputs and settings.
Guéret models a small town and its rural catchment with car, walking and cycling.
Troyes adds buses from a pinned TCAT timetable. The quickstart remains a separate
workflow check.

## Prepare a run

Install the checkout's Pixi environment and Mobility's R packages before timing.
See the [installation guide](../docs/source/installation.md). Stage the
[pinned source files](inputs.md) in a separate folder. Set
`MOBILITY_BENCHMARK_INPUTS` to that folder, which contains `manifest.json`.

Run from the root of the checkout you want to measure.

```sh
pixi run python -m benchmarks.run_case --case gueret --cache fresh --output run-results/gueret-fresh
```

Use a new output directory for each run. Its `.work` folder holds private
package and project caches. Keep enough disk space for a copy of the source
files and the prepared data per run. Use the same input bundle on both revisions.

| Cache mode | Work completed before the timer starts |
| --- | --- |
| `cold` | Check and copy the pinned source files. |
| `fresh` | Stage the source files and prepare reusable population, survey and routing inputs. The measured process runs the simulation. |
| `warm` | Stage the source files and request the same study outputs once. The measured process starts with saved simulation state in a new Python process. |

Both cases save a checkpoint after each simulation step. A warm run can use
those checkpoints when an output needs the simulated plans again.

The timer includes starting the worker, resolving any inputs needed for the
request, computing the batch and writing the numeric tables. The Python worker
stops if it attempts an external network connection. Install runtime dependencies
and fetch source files separately.

## Check the results

`run.json` records the revision, settings, pinned sources, timing and cache size.
`tables/` holds numeric results. `trace.jsonl`, when produced, describes simulation
stages and samples memory for the Python process. It excludes memory used by
routing subprocesses. Cache sizes are bytes on disk at the start and end of
the measured command.

Use the same case, cache mode, benchmark code and runtime on the same machine
when comparing revisions. If the baseline predates the harness, copy the same
`benchmarks/` folder into its checkout and run from there. Keep each revision's
Mobility package editable from its respective checkout.

```sh
pixi run python -m benchmarks.report --baseline run-results/baseline --candidate run-results/candidate --output run-results/comparison
```

Read the branch-to-branch changes alongside the model-to-reference gaps in the
comparison. Changes in mode share are in percentage points. EMP provides activity
schedules and is a model input. The Guéret workplace comparison uses the MOBPRO
reference and identifies the related census job-count input. Use the survey
coverage table to see how many residents were matched or needed survey pooling.

The first Guéret runs assigned all trips to car even though walking and cycling
were available. Troyes used a 12-commune perimeter and the Tuesday 1 December
2026 timetable. It built the bus and connecting walking routes and assigned
zero represented trips to public transport. Check the mode table before
interpreting changes in modeled travel behavior.
