# Batch cache: cold and warm measurement

Measured on 11 December 2026 using the local Limoges fixture with six zones,
two scenarios, one replication, seed 108, a population sample of 10, and two
simulation steps. The batch requested trip counts at step 1, travel time at
step 2, and project free-flow costs. The cold run started with an empty project
folder; reusable package inputs, including the Limousin OSM extract, were
already present. The benchmark prevents downloading that extract. The warm run
repeated the same batch in the same process and project folder.

| Measure | Cold | Warm |
| --- | ---: | ---: |
| Elapsed time | 41.212 s | 1.635 s |
| Peak sampled Python process RSS | 1,038,397,440 bytes | 749,785,088 bytes |
| Peak sampled managed temporary usage | 5,032 bytes | 2,776 bytes |
| Persistent artifact bytes produced | 27,732,674 bytes | 0 bytes |
| Persistent asset builds | 11 | 0 |
| TransportCosts computations | 2 | 1 |
| PathTravelCostsTable builds | 1 | 1 |
| Pooled-run executions | 1 | 0 |
| Metric builds | 2 | 0 |

Persistent bytes are the final sizes of files and markers produced by counted
builds, not operating-system write counters; temporary scratch and overwritten
bytes are excluded. Peak RSS includes the Python process baseline and excludes
child processes. Sampling every 20 ms can miss short peaks. Both runs share one
process, so the warm RSS includes allocations and operating-system caches left
by the cold run. These single observations demonstrate reuse for this fixture,
not a general performance claim. The warm batch still computes its transient
free-flow path-cost table; the two metric files are reused.

Run the opt-in measurement with:

```powershell
$env:MOBILITY_RUN_CACHE_BENCHMARK = "1"
pixi run python -m pytest --local --use-truststore tests/back/integration/test_010a_group_day_trips_cohort_reproducibility.py -k cache_policy_cold_and_warm_measurement -s
```
