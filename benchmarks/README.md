# French study benchmarks

Compare a pull request with `main` on the same machine, using the same Pixi runtime,
case, input bundle and cache mode. Install [Mobility's R packages](../docs/source/installation.md) before running.

| Case | Workload |
| --- | --- |
| `gueret` | Small study with road routing and a workplace comparison |
| `troyes` | Study with routing on a pinned TCAT bus timetable |

Fetch the inputs once. Add `--use-truststore` if your network uses the operating
system's certificate store.

```sh
pixi run python -m benchmarks.fetch_inputs --case gueret --output ../benchmark-inputs/gueret
export MOBILITY_BENCHMARK_INPUTS="$(cd ../benchmark-inputs/gueret && pwd)"
```

Run the same case from each checkout. Use separate output paths and copy this
benchmark harness into the baseline checkout if it predates the harness.

```sh
# From the main checkout
pixi run python -m benchmarks.run_case --case gueret --cache fresh --output ../run-results/main

# From the PR checkout
pixi run python -m benchmarks.run_case --case gueret --cache fresh --output ../run-results/pr
pixi run python -m benchmarks.report --baseline ../run-results/main --candidate ../run-results/pr --output ../run-results/comparison
```

Use `fresh` for simulation timing, `cold` to include input preparation, and
`warm` to measure reuse of saved results. Bring the generated `report.md` or
its timing summary into the PR when you measure a change. The run folders
contain the numeric output tables and simulation trace.
