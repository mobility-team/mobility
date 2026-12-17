import polars as pl
import pytest

from mobility.trips.group_day_trips.results.assets.survey_time_diagnostics import (
    _activity_duration_samples,
    _add_residual_home_time,
    _time_bins,
    _time_series_from_plan_steps,
)


def test_activity_time_series_averages_occupancy_and_fills_home():
    steps = pl.DataFrame({
        "activity": ["work", "shop"], "mode": ["car", "walk"],
        "n_persons": [1.0, 2.0], "departure_time": [8.0, 8.25],
        "arrival_time": [8.125, 8.5], "next_departure_time": [8.5, 9.0],
    }).lazy()
    series = _time_series_from_plan_steps(steps, interval_minutes=15, scope_columns=[])
    series = _add_residual_home_time(series, bins=_time_bins(interval_minutes=15),
                                     total_population=3.0, scope_columns=[])
    for time, expected in {
        "08:00": {"home": 2.0, "in_transit:car": 0.5, "work": 0.5},
        "08:15": {"in_transit:walk": 2.0, "work": 1.0},
        "08:30": {"home": 1.0, "shop": 2.0},
    }.items():
        rows = series.filter(pl.col("time_label") == time).to_dicts()
        assert {row["label"]: row["n_persons"] for row in rows} == pytest.approx(expected)
    totals = series.group_by("time_label").agg(pl.col("n_persons").sum())
    assert totals["n_persons"].to_list() == pytest.approx([3.0] * totals.height)
    with pytest.raises(ValueError, match="positive divisor"):
        _time_series_from_plan_steps(steps, interval_minutes=7, scope_columns=[])


def test_duration_samples_weight_visits_and_exclude_terminal_home():
    steps = pl.DataFrame({
        "scenario": ["default"] * 5, "sensitivity_case": ["base"] * 5,
        "day_type": ["weekday"] * 5, "step": [1] * 5, "replication": [0] * 5,
        "activity_seq_id": [1] * 5, "time_seq_id": [10] * 5,
        "seq_step_index": [1, 1, 2, 3, 4],
        "activity": ["work", "work", "home", "shop", "home"],
        "duration": [4.0, 4.0, 2.0, 1.0, 20.0],
        "n_persons": [2.0, 1.0, 2.0, 1.0, 2.0],
    })
    samples = _activity_duration_samples(steps.lazy(), source="model")
    work = samples.filter(pl.col("activity") == "work").sort("duration")
    assert work["duration"].to_list() == pytest.approx([2.0, 4.0])
    assert work["weight"].to_list() == pytest.approx([2.0, 1.0])
    assert samples.filter(pl.col("activity") == "home")["duration"].to_list() == [1.0]
