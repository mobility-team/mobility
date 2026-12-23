import pytest

from benchmarks.resources import _summarize


def test_interpolates_and_integrates_resource_windows():
    samples = [
        {"timestamp": 100, "monotonic": 0, "memory_bytes": 10, "disk_bytes": 2, "cpu_seconds": 1},
        {"timestamp": 110, "monotonic": 10, "memory_bytes": 30, "disk_bytes": 6, "cpu_seconds": 6},
    ]
    result = _summarize(samples, [(102, 106), (105, 108)])
    assert result["memory_peak_bytes"] == 26
    assert result["memory_byte_seconds"] == pytest.approx(120)
    assert result["memory_average_bytes"] == pytest.approx(20)
    assert result["disk_final_bytes"] == pytest.approx(5.2)
    assert result["cpu_seconds"] == pytest.approx(3)
    assert result["cpu_average_cores"] == pytest.approx(0.5)
    assert result["read_bytes"] is None


def test_missing_or_reset_counters_are_not_counted():
    samples = [
        {"timestamp": 1, "monotonic": 1, "cpu_seconds": 5},
        {"timestamp": 2, "monotonic": 2, "cpu_seconds": 1},
    ]
    result = _summarize(samples, [(1, 2)])
    assert result["cpu_seconds"] is None
    assert result["memory_peak_bytes"] is None



def test_coverage_excludes_missing_samples_and_resets():
    samples = [
        {"timestamp": 0, "monotonic": 0, "cpu_seconds": 1, "memory_bytes": 10},
        {"timestamp": 1, "monotonic": 1, "cpu_seconds": 3},
        {"timestamp": 2, "monotonic": 2, "cpu_seconds": 1, "memory_bytes": 20},
        {"timestamp": 3, "monotonic": 3, "cpu_seconds": 2, "memory_bytes": 30},
    ]
    result, coverage = _summarize(samples, [(0, 3)], with_coverage=True)
    assert result["cpu_seconds"] == 3
    assert coverage["cpu_seconds"] == 2
    assert coverage["memory_bytes"] == 1
    assert result["memory_byte_seconds"] == 25


def test_disk_interpolates_between_infrequent_samples():
    samples = [
        {"timestamp": 0, "monotonic": 0, "disk_bytes": 0},
        {"timestamp": 1, "monotonic": 1},
        {"timestamp": 2, "monotonic": 2, "disk_bytes": 20},
    ]
    result = _summarize(samples, [(0, 2)])
    assert result["disk_final_bytes"] == 20
    assert result["disk_byte_seconds"] == 20


def test_stop_uses_disk_baseline_and_saves_kernel_peak(tmp_path):
    from benchmarks.resources import ResourceMonitor

    monitor = ResourceMonitor("example")
    monitor.samples = [
        {"timestamp": 0, "monotonic": 0, "disk_bytes": 100, "memory_kernel_peak_bytes": 40},
        {"timestamp": 2, "monotonic": 2, "disk_bytes": 120, "memory_kernel_peak_bytes": 50},
    ]
    result = monitor.stop(tmp_path, 0, 2, [(0, 2)])
    assert result["total"]["disk_final_bytes"] == 20
    assert result["measurement"]["memory_kernel_peak_bytes"] == 50
    assert result["measurement"]["total_coverage_seconds"]["disk_bytes"] == 2
    assert (tmp_path / "resources.parquet").exists()



def test_missing_initial_disk_size_does_not_create_later_baseline(tmp_path):
    from benchmarks.resources import ResourceMonitor

    monitor = ResourceMonitor("example")
    monitor.samples = [
        {"timestamp": 0, "monotonic": 0},
        {"timestamp": 1, "monotonic": 1, "disk_bytes": 100},
        {"timestamp": 2, "monotonic": 2, "disk_bytes": 120},
    ]
    result = monitor.stop(tmp_path, 0, 2, [])
    assert result["measurement"]["disk_baseline_bytes"] is None
    assert result["total"]["disk_final_bytes"] is None
    assert result["total"]["disk_byte_seconds"] is None


def test_sample_parses_docker_cgroup_and_network(monkeypatch):
    import subprocess
    from benchmarks.resources import ResourceMonitor

    output = """---cpu.stat
usage_usec 2000000
throttled_usec 500000
---memory.current
4096
---memory.peak
8192
---io.stat
8:0 rbytes=12 wbytes=30
8:1 rbytes=8 wbytes=4
---/proc/net/dev
lo: 999 0 0 0 0 0 0 0 999 0 0 0 0 0 0 0
eth0: 100 0 0 0 0 0 0 0 200 0 0 0 0 0 0 0
"""

    def run(command, **kwargs):
        if command[1] == "exec":
            assert "cat /proc/net/dev" in command[-1]
            return subprocess.CompletedProcess(command, 0, output)
        return subprocess.CompletedProcess(command, 0, '[{"SizeRw": 300}]')

    monkeypatch.setattr(subprocess, "run", run)
    monitor = ResourceMonitor("example")
    monitor._sample(force_disk=True)
    row = monitor.samples[0]
    assert row["cpu_seconds"] == 2
    assert row["throttled_seconds"] == 0.5
    assert row["memory_bytes"] == 4096
    assert row["memory_kernel_peak_bytes"] == 8192
    assert row["read_bytes"] == 20
    assert row["write_bytes"] == 34
    assert row["received_bytes"] == 100
    assert row["sent_bytes"] == 200
    assert row["disk_bytes"] == 300
