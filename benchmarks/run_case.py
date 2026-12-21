"""Run one French study with a controlled starting cache."""

import argparse
from dataclasses import dataclass
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time

from benchmarks.cache import stage_inputs
from benchmarks.cases import CASES


CACHE_MODES = ("cold", "fresh", "warm")


@dataclass(frozen=True)
class PreparedRun:
    """The isolated output directory, worker command and inputs for one repetition."""

    output: Path
    command: list[str]
    environment: dict[str, str]
    metadata: dict


def _git(*arguments):
    return subprocess.check_output(
        ["git", *arguments], cwd=Path(__file__).resolve().parents[1], text=True,
    ).strip()


def _environment():
    rscript = shutil.which("Rscript")
    r_version = None
    if rscript:
        version = subprocess.run(
            [rscript, "--version"], check=True, capture_output=True, text=True,
        )
        r_version = (version.stdout or version.stderr).strip()
    return {
        "os": platform.platform(),
        "machine": platform.machine(),
        "cpu": platform.processor() or os.environ.get("PROCESSOR_IDENTIFIER") or platform.machine(),
        "logical_cpu_count": os.cpu_count(),
        "python": platform.python_version(),
        "r": r_version,
        "package_versions": {
            name: importlib.metadata.version(name)
            for name in ("mobility-tools", "numpy", "polars")
        },
        "thread_settings": {
            name: os.environ.get(name)
            for name in (
                "POLARS_MAX_THREADS", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS",
                "MKL_NUM_THREADS", "RCPP_PARALLEL_NUM_THREADS",
            )
        },
    }


def _peak_rss(path):
    if not path.exists():
        return None
    with path.open(encoding="utf-8") as trace:
        return max((json.loads(line)["rss_peak_bytes"] for line in trace), default=None)


def prepare_case(case, cache, output, bundle):
    """Stage the starting state for one repetition outside its timer."""
    if case not in CASES:
        raise ValueError(f"Unknown benchmark case {case!r}. Choose from {', '.join(CASES)}.")
    if cache not in CACHE_MODES:
        raise ValueError(f"Unknown benchmark cache mode {cache!r}. Choose from {', '.join(CACHE_MODES)}.")
    output = output.resolve()
    output.mkdir(parents=True)
    work = output / ".work"
    sources = stage_inputs(bundle, case, work)
    environment = _environment()
    commit = _git("rev-parse", "HEAD")
    worktree_changes = _git("status", "--porcelain", "--untracked-files=normal").splitlines()
    child_env = os.environ | {
        "MOBILITY_PACKAGE_DATA_FOLDER": str(work / "package"),
        "MOBILITY_PROJECT_DATA_FOLDER": str(work / "project"),
    }
    child_env.pop("MOBILITY_SIMULATION_TRACE", None)
    worker = [sys.executable, "-m", "benchmarks._worker", case, str(work / "inputs")]

    if cache == "fresh":
        subprocess.run([*worker, "prepare", str(work)], env=child_env, check=True)
    elif cache == "warm":
        subprocess.run([*worker, "compute", str(work / "prime")], env=child_env, check=True)

    measure_env = child_env | {"MOBILITY_SIMULATION_TRACE": str(output / "trace.jsonl")}
    return PreparedRun(
        output, [*worker, "compute", str(output)], measure_env, {
            "commit": commit,
            "worktree_changes": worktree_changes,
            "case": case,
            "cache": cache,
            "sources": sources,
            "environment": environment,
        },
    )


def measure_case(run):
    """Measure one invocation of the complete study worker."""
    start = time.perf_counter()
    subprocess.run(run.command, env=run.environment, check=True)
    return time.perf_counter() - start


def finish_case(run, elapsed_seconds):
    """Save run and trace metadata after timing the study worker."""
    output = run.output
    case_metadata = json.loads((output / "case.json").read_text(encoding="utf-8"))
    comparison_sources = case_metadata.pop("sources", [])
    summary = {
        **case_metadata,
        **run.metadata,
        "comparison_sources": comparison_sources,
        "elapsed_seconds": elapsed_seconds,
        "trace_python_peak_rss_bytes": _peak_rss(output / "trace.jsonl"),
        "memory_scope": "Sampled Python process RSS during traced stages",
    }
    (output / "run.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def run_case(case, cache, output, bundle):
    """Stage private input folders, then time a new Python process."""
    run = prepare_case(case, cache, output, bundle)
    return finish_case(run, measure_case(run))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", required=True, help="Name from benchmarks.cases.CASES")
    parser.add_argument("--cache", choices=CACHE_MODES, required=True)
    parser.add_argument("--output", type=Path, required=True, help="New run directory")
    arguments = parser.parse_args()
    bundle = os.environ.get("MOBILITY_BENCHMARK_INPUTS")
    if not bundle:
        parser.error("Set MOBILITY_BENCHMARK_INPUTS to the directory containing the input snapshot.")
    try:
        summary = run_case(arguments.case, arguments.cache, arguments.output, Path(bundle))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Benchmark failed: {error}\n")
    print(f"{arguments.case} ({arguments.cache}): {summary['elapsed_seconds']:.3f} s")


if __name__ == "__main__":
    main()
