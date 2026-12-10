# Shared batch prototype measurements

The prototype was compared on 10 December 2026 using the Limoges local test
fixture: two scenarios, one replication, seed 108, six zones and 156 demand
units. The configured run had three steps; trip counts used step 1 and travel
time used step 2. Both calculations also requested free-flow project costs at
step 1. Metric caches were forced stale for both measurements. Existing input
files were warm, and the existing runner was measured before the batch in the
same Python process.

| Measurement | Existing runner and separate costs | Shared batch |
| --- | ---: | ---: |
| Elapsed time | 10.212 s | 8.254 s |
| Peak sampled Python process RSS | 713,109,504 bytes | 783,060,992 bytes |
| Peak sampled managed temporary usage | 196,661 bytes | 193,261 bytes |
| Transport-cost table builds | 3 | 2 |
| Pooled step advances | 1, 2 | 1, 2 |

Both trip-count and travel-time tables matched. In both paths, the step-1
consumer released its scoped tables before step 2 advanced. The batch shared
the project free-flow table with simulation, avoiding one build.

These are single observations, not a performance claim. The RSS samples are
process totals, not isolated peaks: the second measurement inherits the first
measurement's loaded modules and allocator state. Temporary usage is the total
for the project folder, and sampling every 20 ms can miss short peaks. Measure
in separate fresh processes and on a larger study before drawing conclusions
about memory or speed.

Run the opt-in measurement with the project Pixi environment:

```powershell
$env:MOBILITY_RUN_BATCH_BENCHMARK = "1"
pixi run python -m pytest --local --use-truststore tests/back/integration/test_010a_group_day_trips_cohort_reproducibility.py -k shared_batch_benchmark -s
```
