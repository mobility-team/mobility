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

