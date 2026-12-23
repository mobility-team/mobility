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

