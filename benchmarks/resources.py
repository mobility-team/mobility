"""Sample resource use of a running Linux Docker container."""

import json
import subprocess
import threading
import time
from pathlib import Path

import pandas as pd


class ResourceMonitor:
    """Collect cgroup v2 counters and Docker writable layer size."""

    def __init__(self, container: str):
        self.container = container
        self.samples = []
        self.errors = []
        self._stop = threading.Event()
        self._thread = None
        self._last_disk_sample = None

    def _sample(self, force_disk=False):
        # Read all cgroup files in one exec to keep sampling overhead small.
        script = """for f in cpu.stat memory.current memory.peak io.stat; do
          echo "---$f"; cat "/sys/fs/cgroup/$f" 2>/dev/null; done
          echo "---/proc/net/dev"; cat /proc/net/dev 2>/dev/null"""
        timestamp = time.time()
        monotonic = time.monotonic()
        row = {"timestamp": timestamp, "monotonic": monotonic}
        try:
            result = subprocess.run(
                ["docker", "exec", self.container, "sh", "-c", script],
                capture_output=True, text=True, timeout=5, check=True,
            )
            sections = {}
            section = None
            for line in result.stdout.splitlines():
                if line.startswith("---"):
                    section = line[3:]
                    sections[section] = []
                elif section:
                    sections[section].append(line.strip())
            cpu = dict(
                line.split() for line in sections.get("cpu.stat", [])
                if len(line.split()) == 2
            )
            for source, target in [
                ("usage_usec", "cpu_seconds"),
                ("throttled_usec", "throttled_seconds"),
            ]:
                if source in cpu:
                    row[target] = int(cpu[source]) / 1e6
            memory = sections.get("memory.current", [])
            if memory:
                row["memory_bytes"] = int(memory[0])
            peak = sections.get("memory.peak", [])
            if peak:
                row["memory_kernel_peak_bytes"] = int(peak[0])
            io = {"rbytes": 0, "wbytes": 0}
            found = set()
            for line in sections.get("io.stat", []):
                for part in line.split()[1:]:
                    key, _, value = part.partition("=")
                    if key in io:
                        io[key] += int(value)
                        found.add(key)
            for key, target in [("rbytes", "read_bytes"), ("wbytes", "write_bytes")]:
                if key in found:
                    row[target] = io[key]
            received = sent = 0
            found_network = False
            for line in sections.get("/proc/net/dev", []):
                if ":" in line:
                    interface, values = line.split(":", 1)
                    fields = values.split()
                    if interface.strip() != "lo" and len(fields) >= 16:
                        received += int(fields[0])
                        sent += int(fields[8])
                        found_network = True
            if found_network:
                row.update(received_bytes=received, sent_bytes=sent)
        except (subprocess.SubprocessError, OSError, ValueError) as error:
            self.errors.append(str(error))
        # Inspecting layer size can be expensive, so do it less often.
        if (force_disk or self._last_disk_sample is None
                or monotonic - self._last_disk_sample >= 10):
            self._last_disk_sample = monotonic
            try:
                result = subprocess.run(
                    ["docker", "inspect", "--size", self.container],
                    capture_output=True, text=True, timeout=5, check=True,
                )
                size = json.loads(result.stdout)[0].get("SizeRw")
                if size is not None:
                    row["disk_bytes"] = size
            except (subprocess.SubprocessError, OSError, ValueError, KeyError, IndexError) as error:
                self.errors.append(str(error))
        self.samples.append(row)

    def _run(self):
        while not self._stop.wait(1):
            self._sample()

    def start(self):
        if self._thread is not None:
            raise RuntimeError("Resource monitor has already started")
        self._sample(force_disk=True)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(
        self, output: Path, start: float, end: float,
        simulation: list[tuple[float, float]],
    ) -> dict:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._sample(force_disk=True)
        output = Path(output)
        output.mkdir(parents=True, exist_ok=True)
        columns = sorted(
            {key for row in self.samples for key in row} | {"timestamp", "monotonic"}
        )
        pd.DataFrame(self.samples, columns=columns).to_parquet(
            output / "resources.parquet", index=False,
        )
        # A later size cannot represent the size at the start of the run.
        disk_baseline = self.samples[0].get("disk_bytes") if self.samples else None
        adjusted = [dict(row) for row in self.samples]
        if disk_baseline is not None:
            for row in adjusted:
                if "disk_bytes" in row:
                    row["disk_bytes"] -= disk_baseline
        else:
            for row in adjusted:
                row.pop("disk_bytes", None)
        total, total_coverage = _summarize(adjusted, [(start, end)], with_coverage=True)
        simulation_result, simulation_coverage = _summarize(
            adjusted, simulation, with_coverage=True,
        )
        kernel_peaks = [
            row["memory_kernel_peak_bytes"] for row in self.samples
            if "memory_kernel_peak_bytes" in row
        ]
        return {
            "total": total,
            "simulation": simulation_result,
            "measurement": {
                "scope": ("container cgroup v2 and network namespace; "
                          "writable layer excludes volumes"),
                "sample_count": len(self.samples),
                "first_timestamp": self.samples[0]["timestamp"] if self.samples else None,
                "last_timestamp": self.samples[-1]["timestamp"] if self.samples else None,
                "sample_interval_seconds": 1,
                "disk_sample_interval_seconds": 10,
                "total_coverage_seconds": total_coverage,
                "simulation_coverage_seconds": simulation_coverage,
                "disk_baseline_bytes": disk_baseline,
                "memory_kernel_peak_bytes": max(kernel_peaks) if kernel_peaks else None,
                "errors": self.errors,
                "clock": "Unix timestamps; elapsed time uses monotonic clock",
                "unavailable_fields": [key for key, value in total.items() if value is None],
            },
        }


def _summarize(samples, intervals, with_coverage=False):
    fields = [
        "cpu_seconds", "memory_peak_bytes", "memory_byte_seconds", "disk_peak_bytes",
        "disk_final_bytes", "disk_byte_seconds", "throttled_seconds", "cpu_average_cores",
        "cpu_peak_cores", "memory_average_bytes", "read_bytes", "write_bytes",
        "received_bytes", "sent_bytes",
    ]
    result = dict.fromkeys(fields)
    # Merge overlapping windows to avoid counting the same resource use twice.
    windows = []
    for start, end in sorted(intervals):
        if end <= start:
            continue
        if windows and start <= windows[-1][1]:
            windows[-1] = (windows[-1][0], max(end, windows[-1][1]))
        else:
            windows.append((start, end))
    totals = {}
    durations = {}
    peaks = {}
    final_disk = None
    keys = ("memory_bytes", "disk_bytes", "cpu_seconds", "throttled_seconds",
            "read_bytes", "write_bytes", "received_bytes", "sent_bytes")
    for key in keys:
        # Disk is deliberately sampled less often. Other missing observations leave a gap.
        rows = [row for row in samples if key in row] if key == "disk_bytes" else samples
        for left, right in zip(rows, rows[1:]):
            if key not in left or key not in right or pd.isna(left[key]) or pd.isna(right[key]):
                continue
            wall = right["timestamp"] - left["timestamp"]
            elapsed = right["monotonic"] - left["monotonic"]
            if wall <= 0 or elapsed <= 0:
                continue
            # A reset makes this entire counter interval unavailable.
            if key not in ("memory_bytes", "disk_bytes") and right[key] < left[key]:
                continue
            for start, end in windows:
                a = max(start, left["timestamp"])
                b = min(end, right["timestamp"])
                if b <= a:
                    continue
                fraction_a = (a - left["timestamp"]) / wall
                fraction_b = (b - left["timestamp"]) / wall
                duration = elapsed * (fraction_b - fraction_a)
                v1 = left[key] + (right[key] - left[key]) * fraction_a
                v2 = left[key] + (right[key] - left[key]) * fraction_b
                if key in ("memory_bytes", "disk_bytes"):
                    totals[key] = totals.get(key, 0) + (v1 + v2) * duration / 2
                    durations[key] = durations.get(key, 0) + duration
                    peaks[key] = max(peaks.get(key, v1), v1, v2)
                    if key == "disk_bytes":
                        final_disk = v2
                else:
                    totals[key] = totals.get(key, 0) + v2 - v1
                    durations[key] = durations.get(key, 0) + duration
                    if key == "cpu_seconds":
                        peaks[key] = max(peaks.get(key, 0), (v2 - v1) / duration)
    for key in (
        "cpu_seconds", "throttled_seconds", "read_bytes", "write_bytes",
        "received_bytes", "sent_bytes",
    ):
        result[key] = totals.get(key)
    for key, prefix in [("memory_bytes", "memory"), ("disk_bytes", "disk")]:
        result[prefix + "_peak_bytes"] = peaks.get(key)
        result[prefix + "_byte_seconds"] = totals.get(key)
    result["disk_final_bytes"] = final_disk
    if durations.get("memory_bytes"):
        result["memory_average_bytes"] = totals["memory_bytes"] / durations["memory_bytes"]
    if durations.get("cpu_seconds"):
        result["cpu_average_cores"] = totals["cpu_seconds"] / durations["cpu_seconds"]
        result["cpu_peak_cores"] = peaks["cpu_seconds"]
    return (result, durations) if with_coverage else result


