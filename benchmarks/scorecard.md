# Compare benchmark repetitions

Use a scorecard to check model fit and compute resources across repeated benchmark runs. Each run must have a version 1 `run.json` and the tables described by its study metadata. Failed runs count towards the success total but do not contribute to medians.

```python
from pathlib import Path
from benchmarks.scorecard import write_scorecard

write_scorecard(Path("benchmark-results"))
```

This writes `scorecard.md` and `scorecard.parquet`. The parquet file has one row per run and indicator, including model values, references and signed gaps. Share gaps are in percentage points. Tables with a step column use the last observed step. A missing value remains missing. A single observation has no reported spread.

Match the case, step count and [search profile](docker.md#compare-simulation-effort) when comparing revisions. Older records without a profile appear as `unknown`. Each fit row in the Parquet scorecard includes the corresponding run's CPU time so you can compare model fit with computational cost.

```shell
pixi run python -m benchmarks.compare --baseline benchmark-before --candidate benchmark-after --output comparison
```

Read `comparison/comparison.md` alongside the individual scorecards. Relative changes are unavailable when the baseline is zero. Check the recorded inputs, settings, revisions and environments before interpreting differences. Agreement with EMP is fit to a model input. Mobility uses the longest work stop in each plan to distribute the census total of employed residents. MOBPRO provides usual workplace flows and is related to the census job counts used by Mobility. Neither agreement nor runtime alone validates a study.

The first-result column uses `timings.total`, in seconds. The simulation column uses `timings.simulation`, in seconds. Each row represents one case and requested step count. Memory and disk amounts are shown in GiB, and their accumulated usage in GiB·minutes; the parquet file retains the original byte and byte-second values. Detailed coverage and workplace results remain in parquet. Each fit row contains total and simulation seconds and a path to the run manifest with the resource measurements. Table metadata records scalar coverage details when present. Input checks use the recorded population group hash, which represents the population entering the simulation.
