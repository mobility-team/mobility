"""Run one French study with normal asset downloads in an empty data directory."""

import argparse
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import shutil
import sys
from tempfile import TemporaryDirectory
import time

import mobility
import polars as pl

from benchmarks.alternatives import summarize_alternatives
from benchmarks.cases import CASES
from benchmarks.effort import EFFORTS
from benchmarks.report import write_tables


def population_group_summary(path):
    # Demand comes from the weighted groups. The individual sample only supplies log counts.
    people = pl.read_parquet(path)
    rows = people.sort(people.columns).write_json()
    return {
        "population_groups_sha256": hashlib.sha256(rows.encode()).hexdigest(),
        "population_group_rows": people.height,
        "represented_people": people["weight"].sum(),
    }


def simulation_steps(trace, starts):
    """Align the relative trace times with the container resource samples."""
    origins = {}
    steps = []
    intervals = []
    if trace.exists():
        with trace.open(encoding="utf-8") as lines:
            for line in lines:
                row = json.loads(line)
                if row["operation"] != "simulation step" or row.get("phase") != "outer":
                    continue
                run = row["run_id"]
                if run not in origins:
                    origins[run] = starts[len(origins)]
                origin = origins[run]
                intervals.append((origin + row["start_seconds"], origin + row["end_seconds"]))
                if row["status"] == "ok":
                    steps.append(row["step"])
    return steps, intervals


def run_case(case_name, steps, output, work, gtfs_file=None, skip_r_setup=False, package_data=None, effort="low"):
    """Run once in a dedicated process. Keep downloaded data outside the exported results."""
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError(f"Choose an empty output directory: {output}")
    # Only the shared package data can come from CI. Every study has a fresh project.
    package_data = (package_data or work / "package").resolve()
    trace = work / "trace.jsonl"
    os.environ["MOBILITY_SIMULATION_TRACE"] = str(trace)
    timings = {}
    study = {}
    sources = {}
    downloads = []
    trace_starts = []
    hash_times = []
    status = {"phase": "configuration", "success": False}
    record = {
        "format_version": 1, "benchmark": {"case": case_name, "steps": steps, "effort": effort},
        "study": study, "status": status, "timings": timings,
    }

    def capture_source(path, name, source):
        # Adapters may delete archives as soon as they have read them.
        if name not in sources:
            started_hash = time.perf_counter()
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            sources[name] = {"sha256": digest, "source": source}
            hash_times.append(time.perf_counter() - started_hash)

    def observe(event, args):
        if not recording:
            return
        if event == "mobility.download_file":
            path = Path(args[1]).resolve()
            if path.is_relative_to(package_data):
                name = "package/" + path.relative_to(package_data).as_posix()
                capture_source(path, name, str(args[0]).split("?")[0])
            elif path.is_relative_to(work):
                capture_source(path, path.relative_to(work).as_posix(), str(args[0]).split("?")[0])
        elif event == "mobility.download_duration":
            downloads.append(args)
        elif event == "open" and args[0] == str(trace) and args[1] == "a":
            # The trace opens once per coordinated run, just after its clock starts.
            trace_starts.append(time.time())

    recording = True
    sys.addaudithook(observe)
    started = time.time()
    try:
        mobility.set_params(
            package_data_folder_path=package_data, project_data_folder_path=work / "project",
            r_packages=not skip_r_setup, track_project_cache=False, logging_level="WARNING",
        )
        if gtfs_file:
            capture_source(gtfs_file, "inputs/tcat.zip", gtfs_file.name)
        status["phase"] = "study"
        study_start = time.time()
        options = {"effort": effort} if case_name == "gueret" else {}
        batch, metadata, population = CASES[case_name].build_case(steps, gtfs_file, **options)
        study.update(metadata)
        record["environment"] = {
            "python": platform.python_version(),
            "package_versions": {
                name: importlib.metadata.version(name) for name in ("mobility-tools", "numpy", "polars")
            },
        }
        study["thread_settings"] = {
            key: os.environ.get(key) for key in (
                "POLARS_MAX_THREADS", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS",
                "MKL_NUM_THREADS", "RCPP_PARALLEL_NUM_THREADS",
            )
        }
        results = batch.compute()
        if "alternative_diagnostics" in results:
            tables, study["alternatives"] = summarize_alternatives(results)
            del results["alternative_diagnostics"], results["alternative_plan_steps"]
            results.update(tables)
        status["phase"] = "table_writing"
        writing = time.time()
        study["table_metadata"] = write_tables(output, results)
        finished = time.time()
        record["finished_at"] = finished
        timings.update(total=finished - started, table_writing=finished - writing)
        status["phase"] = "verification"
        study.update(population_group_summary(population.cache_path["population_groups"]))
        status.update(success=True, phase="complete", exit_code=0)
    finally:
        recording = False
        completed, intervals = simulation_steps(trace, trace_starts)
        study["completed_steps"] = len(completed)
        record["simulation_intervals"] = intervals
        record["sources"] = [{"path": name, **details} for name, details in sorted(sources.items())]
        record["download_retries"] = sum((attempts or 1) - 1 for _, attempts in downloads) if downloads else None
        timings["source_hashing"] = sum(hash_times)
        timings["study_downloads"] = sum(duration for duration, _ in downloads) if downloads else None
        timings["simulation"] = sum(end - start for start, end in intervals) if intervals else None
        if status["success"] and completed != list(range(1, steps + 1)):
            status.update(success=False, phase="verification")
        if status["success"]:
            timings["asset_preparation"] = intervals[0][0] - study_start
            timings["output_production"] = finished - intervals[-1][1]
        else:
            status["exit_code"] = 1
            if trace.exists():
                shutil.copyfile(trace, output / "trace.jsonl")
        (output / "run.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    if not status["success"]:
        raise RuntimeError(f"Expected steps 1 through {steps}, observed {completed}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, required=True)
    parser.add_argument("--steps", type=int)
    parser.add_argument("--effort", choices=EFFORTS, default="low")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--gtfs-file", type=Path)
    parser.add_argument("--skip-r-setup", action="store_true")
    parser.add_argument("--package-data", type=Path, help="Directory restored from the CI input bundle")
    args = parser.parse_args()
    steps = CASES[args.case].STEPS if args.steps is None else args.steps
    if args.case != "gueret" and args.effort != "low":
        parser.error("Search profiles are available for Guéret only.")
    if steps < 1:
        parser.error("--steps must be positive")
    if (args.case == "troyes") != bool(args.gtfs_file):
        parser.error("Provide --gtfs-file for Troyes only.")
    with TemporaryDirectory(ignore_cleanup_errors=True) as work:
        run_case(args.case, steps, args.output, Path(work).resolve(), args.gtfs_file, args.skip_r_setup, args.package_data, args.effort)


if __name__ == "__main__":
    main()
