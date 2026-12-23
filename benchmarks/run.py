"""Run independent cold benchmarks in resource-limited Docker containers."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import ssl
import subprocess
import time
import uuid

from benchmarks.resources import ResourceMonitor
from benchmarks.scorecard import write_scorecard
from benchmarks.effort import EFFORTS

IMAGE = "ghcr.io/mobility-team/mobility-ci:ubuntu-24.04-r-4.4.1-py3.12"
REPOSITORY = "https://github.com/mobility-team/mobility.git"
BUNDLE_URL = "https://github.com/mobility-team/mobility/releases/download/ci-inputs-v7/mobility-ci-inputs-v7.zip"
BUNDLE_SHA256 = "24050c2997e79a2b7c4b28adafd949a6fb49cbcbb9550b6a7843689d33b86128"
ROOT = Path(__file__).resolve().parents[1]


def harness_digest():
    """Identify the Python harness copied into the container, including local edits."""
    digest = hashlib.sha256()
    for path in sorted((ROOT / "benchmarks").rglob("*.py")):
        digest.update(path.relative_to(ROOT).as_posix().encode("utf-8") + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def command(args, log, capture=False):
    """Stream command output to the log, including during long setup steps."""
    log.write("\n$ " + " ".join(map(str, args)) + "\n")
    log.flush()
    process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               text=True, encoding="utf-8", errors="replace")
    lines = []
    try:
        for line in process.stdout:
            log.write(line)
            log.flush()
            if capture:
                lines.append(line)
        code = process.wait()
    except KeyboardInterrupt:
        process.kill()
        process.wait()
        raise
    if code:
        raise subprocess.CalledProcessError(code, args)
    return "".join(lines).strip() if capture else None


def run_one(revision, case, steps, repetition, output, harness_revision=None, ca_file=None,
            effort="low", harness_sha256=None):
    output.mkdir(parents=True, exist_ok=False)
    name = "mobility-benchmark-" + uuid.uuid4().hex[:12]
    result = {
        "format_version": 1,
        "benchmark": {"revision": harness_revision or revision, "case": case,
                      "steps": steps, "repetition": repetition, "effort": effort},
        "environment": {"revision": revision, "host_os": platform.platform(),
                        "host_cpu": platform.processor(), "host_logical_cpus": os.cpu_count(),
                        "harness_sha256": harness_sha256 or harness_digest(), "image": IMAGE,
                        "input_bundle": {"url": BUNDLE_URL, "sha256": BUNDLE_SHA256},
                        "ca_sha256": hashlib.sha256(ca_file.read_bytes()).hexdigest() if ca_file else None},
        "study": {}, "sources": [], "timings": {}, "resources": {},
        "status": {"success": False, "phase": "image", "exit_code": None,
                   "first_attempt_success": False, "manual_intervention": False},
    }
    env, status, timings = result["environment"], result["status"], result["timings"]
    monitor = started = finished = None
    intervals = []
    created = case_started = interrupted = False
    docker = ["docker"]
    execute = docker + ["exec", name]
    work = docker + ["exec", "-w", "/work/mobility", name]
    python = work + ["/opt/venv-ci/bin/python"]

    def save():
        temporary = output / "run.json.tmp"
        temporary.write_text(json.dumps(result, indent=2), encoding="utf-8")
        temporary.replace(output / "run.json")

    save()
    with (output / "run.log").open("w", encoding="utf-8") as log:
        def phase(label, args, capture=False):
            status["phase"] = label
            save()
            start = time.time()
            try:
                return command(args, log, capture)
            finally:
                timings[label] = time.time() - start
                save()

        try:
            env["docker_version"] = command(docker + ["version", "--format", "{{json .}}"], log, True)
            env["image_preexisting"] = subprocess.run(
                docker + ["image", "inspect", IMAGE], stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL).returncode == 0
            if env["image_preexisting"]:
                timings["image"] = 0.0
            else:
                phase("image", docker + ["pull", IMAGE])
            env["image_digest"] = command(docker + ["image", "inspect", IMAGE,
                                         "--format", "{{json .RepoDigests}}"], log, True)
            threads = ["OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
                       "POLARS_MAX_THREADS", "RCPP_PARALLEL_NUM_THREADS"]
            env["input_bundle"] = {"url": BUNDLE_URL, "sha256": BUNDLE_SHA256}
            thread_args = []
            thread_args.extend(item for key in threads for item in ("-e", f"{key}=4"))
            if ca_file:
                bundle = "/etc/ssl/certs/ca-certificates.crt"
                for setting in (f"REQUESTS_CA_BUNDLE={bundle}", f"SSL_CERT_FILE={bundle}",
                                f"CURL_CA_BUNDLE={bundle}", "UV_NATIVE_TLS=true"):
                    thread_args += ["-e", setting]
                env["ca_sha256"] = hashlib.sha256(ca_file.read_bytes()).hexdigest()
            # A failed or interrupted docker run can still leave a container behind.
            created = True
            phase("startup", docker + ["run", "-d", "--name", name, "--cpus", "4",
                  "--memory", "16g", "--memory-swap", "16g"] + thread_args +
                  [IMAGE, "sleep", "infinity"])
            limits = json.loads(command(docker + ["inspect", name, "--format",
                                                  "{{json .HostConfig}}"], log, True))
            expected = {"NanoCpus": 4_000_000_000, "Memory": 16 * 1024**3,
                        "MemorySwap": 16 * 1024**3}
            if any(limits[key] != value for key, value in expected.items()):
                raise ValueError("Docker did not apply the requested CPU and memory limits")
            env["limits"] = {key: limits[key] for key in expected}
            cgroups = command(execute + ["bash", "-c", "cat /sys/fs/cgroup/cpu.max "
                              "/sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.swap.max"], log, True).splitlines()
            cpu = cgroups[0].split() if cgroups else []
            if (len(cgroups) != 3 or len(cpu) != 2 or not all(v.isdigit() for v in cpu)
                    or int(cpu[0]) != 4 * int(cpu[1]) or cgroups[1:] != [str(16 * 1024**3), "0"]):
                raise ValueError(f"Container cgroup limits do not match requested limits: {cgroups}")
            env["cgroup_limits"] = cgroups
            monitor = ResourceMonitor(name)
            monitor.start()
            if ca_file:
                phase("ca_copy", docker + ["cp", str(ca_file), name + ":/usr/local/share/ca-certificates/mobility-benchmark.crt"])
                phase("ca_install", execute + ["update-ca-certificates"])
            started = time.time()
            phase("checkout", execute + ["bash", "-c", f"git clone {REPOSITORY} /work/mobility && "
                  f"git -C /work/mobility checkout --detach {revision}"])
            checked_out = command(execute + ["git", "-C", "/work/mobility", "rev-parse", "HEAD"], log, True)
            if checked_out != revision:
                raise ValueError(f"Checkout mismatch: {checked_out} != {revision}")
            env["checkout_revision"] = checked_out
            phase("dependencies", work + ["uv", "pip", "sync", "--python", "/opt/venv-ci/bin/python", "requirements-ci.txt"])
            phase("package_install", work + ["uv", "pip", "install", "--python", "/opt/venv-ci/bin/python", "-e", ".", "--no-deps"])
            phase("r_setup", work + ["Rscript", "-e", "options(repos = c(mobilityteam = 'https://mobility-team.r-universe.dev', CRAN = Sys.getenv('RSPM'))); pak::pkg_install('deps::.')"])
            bundle_path = "/tmp/mobility-ci-inputs-v7.zip"
            phase("bundle_download", execute + ["curl", "--fail", "--location", "--retry", "3", "--output", bundle_path, BUNDLE_URL])
            phase("bundle_verify", execute + ["bash", "-c", f"echo '{BUNDLE_SHA256}  {bundle_path}' | sha256sum --check"])
            phase("bundle_restore", python + [".github/scripts/ci_input_bundle.py", "restore", bundle_path, "/root/.mobility/data"])
            phase("harness_copy", docker + ["cp", str(ROOT / "benchmarks"), name + ":/work/mobility/"])
            imported = command(python + ["-c", "import mobility; print(mobility.__file__)"], log, True)
            env["mobility_path"] = imported.splitlines()[-1]
            if not env["mobility_path"].startswith("/work/mobility/"):
                raise ValueError(f"Unexpected Mobility import: {imported}")
            case_started = True
            phase("case", python + ["-m", "benchmarks.run_case", "--case", case,
                  "--steps", str(steps), "--effort", effort, "--output", "/tmp/benchmark-result", "--skip-r-setup",
                  "--package-data", "/root/.mobility/data"])
            finished = time.time()
            status.update(success=True, exit_code=0)
        except (Exception, KeyboardInterrupt) as error:
            finished = finished or time.time()
            interrupted = isinstance(error, KeyboardInterrupt)
            status.update(success=False, exit_code=getattr(error, "returncode", None),
                          error="Interrupted" if interrupted else str(error))
            log.write(f"\nERROR: {status['error']}\n")
        finally:
            # Only the case writes results; setup failures have nothing to export.
            if case_started:
                exported = output / "container-output"
                exported.mkdir(exist_ok=True)
                if status["success"]:
                    status["phase"] = "export"
                save()
                try:
                    export_start = time.time()
                    command(docker + ["cp", name + ":/tmp/benchmark-result/.", str(exported)], log)
                    timings["export"] = time.time() - export_start
                    inner = json.loads((exported / "run.json").read_text(encoding="utf-8"))
                    for key in ("study", "sources", "download_retries"):
                        if key in inner:
                            result[key] = inner[key]
                    env.update(inner.get("environment", {}))
                    env["revision"] = revision
                    timings.update(inner.get("timings", {}))
                    intervals = inner.get("simulation_intervals", [])
                    finished = inner.get("finished_at", finished)
                    if not status["success"]:
                        status["container_status"] = inner.get("status")
                        if status["phase"] == "case" and inner.get("status", {}).get("phase"):
                            status["phase"] = inner["status"]["phase"]
                    if status["success"]:
                        result["sources"].append({"path": "mobility-ci-inputs-v7.zip", "sha256": BUNDLE_SHA256})
                        status["phase"] = "complete"
                except (Exception, KeyboardInterrupt) as error:
                    interrupted = interrupted or isinstance(error, KeyboardInterrupt)
                    message = "Interrupted" if isinstance(error, KeyboardInterrupt) else str(error)
                    if status["success"]:
                        status.update(success=False, phase="export", error=message,
                                      exit_code=getattr(error, "returncode", None))
                    else:
                        status["export_error"] = message
                finally:
                    for path in exported.iterdir():
                        if path.name != "run.json":
                            shutil.move(str(path), str(output / path.name))
                    shutil.rmtree(exported, ignore_errors=True)
            if started is not None:
                result["started_at"] = started
                result["finished_at"] = finished or time.time()
                result["simulation_intervals"] = intervals
                timings["total"] = result["finished_at"] - started
            if monitor is not None:
                try:
                    result["resources"] = monitor.stop(output, started or time.time(),
                                                       finished or time.time(), intervals)
                except Exception as error:
                    if status["success"]:
                        status.update(success=False, phase="resources", error=str(error))
                    else:
                        status["resource_error"] = str(error)
            if created:
                subprocess.run(docker + ["rm", "-f", name], stdout=log, stderr=log, check=False)
            status["first_attempt_success"] = status["success"]
            save()
    if interrupted:
        raise KeyboardInterrupt
    return status["success"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", default="origin/main", help="Public GitHub revision (default: origin/main)")
    parser.add_argument("--case", choices=["gueret"], required=True)
    parser.add_argument("--steps", type=int, nargs="+", required=True)
    parser.add_argument("--effort", nargs="+", choices=EFFORTS, default=["low"])
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--ca-file", type=Path, help="One public PEM CA certificate")
    parser.add_argument("--resume", action="store_true", help="Continue a matching sweep without overwriting existing runs")
    args = parser.parse_args()
    if args.repetitions < 1 or any(step < 1 for step in args.steps):
        parser.error("steps and repetitions must be positive")
    if len(set(args.steps)) != len(args.steps) or len(set(args.effort)) != len(args.effort):
        parser.error("steps and effort profiles must not contain duplicates")
    if args.ca_file:
        try:
            pem = args.ca_file.read_text(encoding="ascii").strip()
            if not re.fullmatch(r"-----BEGIN CERTIFICATE-----\s+[A-Za-z0-9+/=\s]+-----END CERTIFICATE-----", pem):
                raise ValueError("expected exactly one public PEM certificate")
            ssl.create_default_context(cadata=pem)
            details = subprocess.run(["openssl", "x509", "-noout", "-ext", "basicConstraints"],
                                     input=pem, text=True, capture_output=True, check=True)
            if "CA:TRUE" not in details.stdout:
                raise ValueError("certificate must have the CA basic constraint")
        except (OSError, UnicodeError, ValueError, ssl.SSLError, subprocess.CalledProcessError) as error:
            parser.error(f"Invalid CA certificate: {error}")
    revision = subprocess.check_output(["git", "rev-parse", "--verify", args.revision + "^{commit}"],
                                       cwd=ROOT, text=True).strip()
    harness = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    harness_sha = harness_digest()
    ca_sha = hashlib.sha256(args.ca_file.read_bytes()).hexdigest() if args.ca_file else None
    args.output.mkdir(parents=True, exist_ok=True)
    runs = []
    for effort in args.effort:
        for steps in args.steps:
            for repetition in range(1, args.repetitions + 1):
                path = args.output / f"{args.case}-{effort}-{steps}-{repetition}"
                runs.append((effort, steps, repetition, path))
                if not path.exists():
                    continue
                if not args.resume:
                    parser.error(f"Run directory already exists: {path}; use --resume")
                try:
                    record = json.loads((path / "run.json").read_text(encoding="utf-8"))
                    benchmark, env = record["benchmark"], record["environment"]
                    expected = {"revision": harness, "case": args.case, "steps": steps,
                                "repetition": repetition, "effort": effort}
                    if (benchmark != expected or env.get("revision") != revision
                            or env.get("harness_sha256") != harness_sha or env.get("image") != IMAGE
                            or env.get("input_bundle") != {"url": BUNDLE_URL, "sha256": BUNDLE_SHA256}
                            or env.get("ca_sha256") != ca_sha):
                        raise ValueError("revision or settings differ")
                    if not isinstance(record["status"]["success"], bool):
                        raise ValueError("missing run status")
                except (OSError, ValueError, KeyError, TypeError) as error:
                    parser.error(f"Cannot resume {path}: {error}")
    successes = []
    for effort, steps, repetition, path in runs:
        if path.exists():
            record = json.loads((path / "run.json").read_text(encoding="utf-8"))
            successes.append(record["status"]["success"])
            print(f"Keeping existing {'successful' if successes[-1] else 'failed'} run: {path}")
            continue
        successes.append(run_one(revision, args.case, steps, repetition, path, harness,
                                 args.ca_file, effort, harness_sha))
    write_scorecard(args.output)
    return 0 if all(successes) else 1


if __name__ == "__main__":
    raise SystemExit(main())
