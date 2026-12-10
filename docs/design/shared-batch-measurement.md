# Shared batch prototype measurements

The prototype was compared on 10 December 2026 using the Limoges local test
fixture: two scenarios, one replication, seed 108, six zones and a configured
population sample size of 50. The model had three steps; trip counts used
step 1 and travel time used step 2. Both calculations also requested free-flow
project costs at step 1. Metric caches were forced stale for both measurements.
Population and input files were prepared before timing. Each path ran in a
separate Python process; the existing runner was measured first.

| Measurement | Existing runner and separate costs | Shared batch |
| --- | ---: | ---: |
| Elapsed time | 10.344 s | 9.541 s |
| Peak sampled Python process RSS | 983,523,328 bytes | 711,565,312 bytes |
| Peak sampled managed temporary usage | 196,699 bytes | 193,261 bytes |
| Peak temporary usage above starting level | 8,470 bytes | 5,032 bytes |
| Transport-cost table builds | 3 | 2 |
| Pooled step advances | 1, 2 | 1, 2 |

Both paths reduced the step-1 output and released its scoped tables before
advancing step 2. The batch shared the project free-flow table with simulation,
avoiding one build. A separate integration test compares the output tables.

These are single observations on a small study, not a performance claim.
The operating-system cache may have warmed between the two runs. RSS is the
Python process total and excludes child processes; temporary usage is the total
for the project folder. Sampling every 20 ms can miss short peaks. Repeat on a
larger study and alternate execution order before drawing conclusions.

Run the opt-in measurement in two fresh processes:

```powershell
$env:MOBILITY_RUN_BATCH_BENCHMARK = "1"
$env:MOBILITY_BATCH_BENCHMARK_SAMPLE = "50"
$env:MOBILITY_BATCH_BENCHMARK_PATH = "existing"
pixi run python -m pytest --local --use-truststore tests/back/integration/test_010a_group_day_trips_cohort_reproducibility.py -k shared_batch_benchmark -s
$env:MOBILITY_BATCH_BENCHMARK_PATH = "batch"
pixi run python -m pytest --local --use-truststore tests/back/integration/test_010a_group_day_trips_cohort_reproducibility.py -k shared_batch_benchmark -s
```
