"""Run independent cold benchmarks in resource-limited Docker containers."""

import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time
import uuid

from benchmarks.resources import ResourceMonitor
from benchmarks.scorecard import write_scorecard

IMAGE = "ubuntu:24.04"
REPOSITORY = "https://github.com/mobility-team/mobility.git"
ROOT = Path(__file__).resolve().parents[1]


def command(args, log, capture=False):
    """Run a command and keep its output in the repetition log."""
    log.write("\n$ " + " ".join(map(str, args)) + "\n")
    log.flush()
    process = subprocess.Popen(
        args,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    lines = []
    for line in process.stdout:
        log.write(line)
        log.flush()
        if capture:
            lines.append(line)
    code = process.wait()
    if code:
        raise subprocess.CalledProcessError(code, args)
    return "".join(lines).strip() if capture else None


def run_one(revision, case, steps, repetition, output, harness_revision=None):
    output.mkdir(parents=True, exist_ok=False)
    name = "mobility-benchmark-" + uuid.uuid4().hex[:12]
    result = {
        "format_version": 1,
        "benchmark": {
            "revision": harness_revision or revision,
            "case": case,
            "steps": steps,
            "repetition": repetition,
        },
        "environment": {
            "revision": revision,
            "host_os": platform.platform(),
            "host_cpu": platform.processor(),
            "host_logical_cpus": os.cpu_count(),
        },
        "study": {},
        "sources": {},
        "status": {
            "success": False,
            "phase": "image",
            "exit_code": None,
            "first_attempt": True,
            "manual_intervention": False,
        },
        "timings": {},
        "resources": {},
    }
    monitor = None
    started = None
    finished = None
    intervals = []
    created = False

    def save():
        temporary = output / "run.json.tmp"
        temporary.write_text(json.dumps(result, indent=2), encoding="utf-8")
        temporary.replace(output / "run.json")

    save()
    with (output / "run.log").open("w", encoding="utf-8") as log:

        def phase(name_, args, capture=False):
            result["status"]["phase"] = name_
            save()
            start = time.time()
            try:
                return command(args, log, capture)
            finally:
                result["timings"][name_] = time.time() - start
                save()

        try:
            result["environment"]["docker_version"] = command(
                ["docker", "version", "--format", "{{json .}}"], log, True
            )
            result["environment"]["image_preexisting"] = (
                subprocess.run(
                    ["docker", "image", "inspect", IMAGE],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                ).returncode
                == 0
            )
            if result["environment"]["image_preexisting"]:
                result["timings"]["image"] = 0.0
                save()
            else:
                phase("image", ["docker", "pull", IMAGE])
            result["environment"]["image_digest"] = command(
                [
                    "docker",
                    "image",
                    "inspect",
                    IMAGE,
                    "--format",
                    "{{json .RepoDigests}}",
                ],
                log,
                True,
            )
            phase(
                "startup",
                [
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    name,
                    "--cpus",
                    "4",
                    "--memory",
                    "16g",
                    "--memory-swap",
                    "16g",
                    "-e",
                    "OMP_NUM_THREADS=4",
                    "-e",
                    "OPENBLAS_NUM_THREADS=4",
                    "-e",
                    "MKL_NUM_THREADS=4",
                    "-e",
                    "POLARS_MAX_THREADS=4",
                    "-e",
                    "RCPP_PARALLEL_NUM_THREADS=4",
                    IMAGE,
                    "sleep",
                    "infinity",
                ],
            )
            created = True
            limits = json.loads(
                command(
                    ["docker", "inspect", name, "--format", "{{json .HostConfig}}"],
                    log,
                    True,
                )
            )
            if (
                limits["NanoCpus"] != 4_000_000_000
                or limits["Memory"] != 16 * 1024**3
                or limits["MemorySwap"] != 16 * 1024**3
            ):
                raise ValueError(
                    "Docker did not apply the requested CPU and memory limits"
                )
            result["environment"]["limits"] = {
                key: limits[key] for key in ("NanoCpus", "Memory", "MemorySwap")
            }
            cgroups = command(
                [
                    "docker",
                    "exec",
                    name,
                    "bash",
                    "-c",
                    "cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.swap.max",
                ],
                log,
                True,
            ).splitlines()
            cpu = cgroups[0].split() if cgroups else []
            if (
                len(cgroups) != 3
                or len(cpu) != 2
                or not all(value.isdigit() for value in cpu)
                or int(cpu[0]) != 4 * int(cpu[1])
                or cgroups[1:] != [str(16 * 1024**3), "0"]
            ):
                raise ValueError(
                    f"Container cgroup limits do not match requested limits: {cgroups}"
                )
            result["environment"]["cgroup_limits"] = cgroups
            monitor = ResourceMonitor(name)
            monitor.start()
            started = time.time()
            phase(
                "system_tools",
                [
                    "docker",
                    "exec",
                    name,
                    "bash",
                    "-c",
                    "apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y git curl ca-certificates build-essential pkg-config libcurl4-openssl-dev",
                ],
            )
            phase(
                "checkout",
                [
                    "docker",
                    "exec",
                    name,
                    "bash",
                    "-c",
                    f"git clone {REPOSITORY} /work/mobility && git -C /work/mobility checkout --detach {revision}",
                ],
            )
            checked_out = command(
                [
                    "docker",
                    "exec",
                    name,
                    "git",
                    "-C",
                    "/work/mobility",
                    "rev-parse",
                    "HEAD",
                ],
                log,
                True,
            )
            if checked_out != revision:
                raise ValueError(f"Checkout mismatch: {checked_out} != {revision}")
            result["environment"]["checkout_revision"] = checked_out
            phase(
                "tool_install",
                [
                    "docker",
                    "exec",
                    name,
                    "bash",
                    "-o",
                    "pipefail",
                    "-c",
                    "curl -fsSL https://pixi.sh/install.sh | bash",
                ],
            )
            phase(
                "dependencies",
                [
                    "docker",
                    "exec",
                    "-w",
                    "/work/mobility",
                    name,
                    "/root/.pixi/bin/pixi",
                    "install",
                ],
            )
            phase(
                "r_setup",
                [
                    "docker",
                    "exec",
                    "-w",
                    "/work/mobility",
                    name,
                    "/root/.pixi/bin/pixi",
                    "run",
                    "python",
                    "-c",
                    "import mobility; mobility.set_params()",
                ],
            )
            phase(
                "harness_copy",
                ["docker", "cp", str(ROOT / "benchmarks"), name + ":/work/mobility/"],
            )
            imported_path = command(
                [
                    "docker",
                    "exec",
                    "-w",
                    "/work/mobility",
                    name,
                    "/root/.pixi/bin/pixi",
                    "run",
                    "python",
                    "-c",
                    "import mobility; print(mobility.__file__)",
                ],
                log,
                True,
            )
            imported_path = imported_path.splitlines()[-1]
            result["environment"]["mobility_path"] = imported_path
            if not imported_path.startswith("/work/mobility/"):
                raise ValueError(f"Unexpected Mobility import: {imported_path}")
            phase(
                "case",
                [
                    "docker",
                    "exec",
                    "-w",
                    "/work/mobility",
                    name,
                    "/root/.pixi/bin/pixi",
                    "run",
                    "python",
                    "-m",
                    "benchmarks.run_case",
                    "--case",
                    case,
                    "--steps",
                    str(steps),
                    "--output",
                    "/tmp/benchmark-result",
                    "--skip-r-setup",
                ],
            )
            finished = time.time()
            exported = output / "container-output"
            exported.mkdir()
            phase(
                "export",
                ["docker", "cp", name + ":/tmp/benchmark-result/.", str(exported)],
            )
            inner = json.loads((exported / "run.json").read_text(encoding="utf-8"))
            for path in exported.iterdir():
                if path.name != "run.json":
                    shutil.move(str(path), str(output / path.name))
            for key in ("study", "sources"):
                result[key] = inner.get(key, {})
            result["environment"].update(inner.get("environment", {}))
            result["environment"]["revision"] = revision
            result["timings"].update(inner.get("timings", {}))
            finished = inner.get("finished_at", finished)
            result["download_retries"] = inner.get("download_retries", [])
            intervals = inner.get("simulation_intervals", [])
            result["timings"]["total"] = finished - started
            result["status"].update(success=True, phase="complete", exit_code=0)
        except Exception as error:
            failed_at = finished or time.time()
            finished = failed_at
            result["status"].update(
                exit_code=getattr(error, "returncode", None), error=str(error)
            )
            log.write(f"\nERROR: {error}\n")
            if started is not None:
                result["timings"]["total"] = failed_at - started
            if created:
                exported = output / "container-output"
                exported.mkdir(exist_ok=True)
                subprocess.run(
                    ["docker", "cp", name + ":/tmp/benchmark-result/.", str(exported)],
                    stdout=log,
                    stderr=log,
                    check=False,
                )
                partial_path = exported / "run.json"
                if partial_path.exists():
                    try:
                        partial = json.loads(partial_path.read_text(encoding="utf-8"))
                        for key in ("study", "sources", "download_retries"):
                            if key in partial:
                                result[key] = partial[key]
                        result["timings"].update(partial.get("timings", {}))
                        intervals = partial.get("simulation_intervals", [])
                        result["status"]["container_status"] = partial.get("status")
                        finished = partial.get("finished_at", failed_at)
                        if started is not None:
                            result["timings"]["total"] = finished - started
                    except (ValueError, OSError) as partial_error:
                        log.write(f"Cannot read partial result: {partial_error}\n")
        finally:
            if monitor is not None:
                try:
                    result["resources"] = monitor.stop(
                        output,
                        started or time.time(),
                        finished or time.time(),
                        intervals,
                    )
                except Exception as error:
                    if result["status"]["success"]:
                        result["status"].update(
                            success=False, phase="resources", error=str(error)
                        )
                    else:
                        result["status"]["resource_error"] = str(error)
            if created:
                subprocess.run(
                    ["docker", "rm", "-f", name], stdout=log, stderr=log, check=False
                )
            save()
    return result["status"]["success"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--revision",
        default="origin/main",
        help="Public GitHub revision (default: origin/main)",
    )
    parser.add_argument("--case", choices=["gueret"], required=True)
    parser.add_argument("--steps", type=int, nargs="+", required=True)
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.repetitions < 1 or any(step < 1 for step in args.steps):
        parser.error("steps and repetitions must be positive")
    revision = subprocess.check_output(
        ["git", "rev-parse", "--verify", args.revision + "^{commit}"],
        cwd=ROOT,
        text=True,
    ).strip()
    harness_revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    args.output.mkdir(parents=True, exist_ok=True)
    successes = []
    for steps in args.steps:
        for repetition in range(1, args.repetitions + 1):
            successes.append(
                run_one(
                    revision,
                    args.case,
                    steps,
                    repetition,
                    args.output / f"{args.case}-{steps}-{repetition}",
                    harness_revision,
                )
            )
    write_scorecard(args.output)
    return 0 if all(successes) else 1


if __name__ == "__main__":
    raise SystemExit(main())
