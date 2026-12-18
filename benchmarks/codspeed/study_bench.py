"""Run the Guéret study once per CodSpeed sample."""

from itertools import count
import os
from pathlib import Path

import pytest

from benchmarks.run_case import finish_case, measure_case, prepare_case


pytestmark = pytest.mark.skipif(
    "MOBILITY_BENCHMARK_INPUTS" not in os.environ,
    reason="The CodSpeed job needs the pinned Guéret input bundle.",
)


@pytest.mark.parametrize("cache", [os.environ.get("MOBILITY_CODSPEED_CACHE", "fresh")])
def test_gueret(benchmark, tmp_path, cache):
    bundle = Path(os.environ["MOBILITY_BENCHMARK_INPUTS"])
    output = Path(os.environ["MOBILITY_CODSPEED_OUTPUT"]) if "MOBILITY_CODSPEED_OUTPUT" in os.environ else tmp_path
    repetitions = count(1)

    def setup():
        path = output / f"round-{next(repetitions)}"
        return (prepare_case("gueret", cache, path, bundle),), {}

    def target(run):
        # Keep the same timing boundary as the local command. Finalize after the
        # measurement so parsing the trace and checking cache behavior stays outside it.
        elapsed[run.output] = measure_case(run)
        return elapsed[run.output]

    def teardown(run):
        finish_case(run, elapsed.pop(run.output))

    elapsed = {}
    benchmark.pedantic(
        target,
        setup=setup,
        teardown=teardown,
        iterations=1,
        rounds=2,
        warmup_rounds=int(cache == "fresh"),
    )
