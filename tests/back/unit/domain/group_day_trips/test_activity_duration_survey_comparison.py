from types import SimpleNamespace

import polars as pl
import pytest

from mobility.trips.group_day_trips.results.assets.survey_time_diagnostics import (
    ActivityDurationDistribution, _activity_duration_samples,
)


def test_activity_comparison_uses_defined_seeds_and_full_bin_domain():
    reference = SimpleNamespace(population_coverage=pl.DataFrame({
        "home_zone_id": ["z"], "support": ["exact"], "n_persons": [100.0],
    }))
    calculation = ActivityDurationDistribution(
        plan_steps=[], reference_plan_steps=None, scenario_cases=[("default", "base")],
        day_type="weekday", iterations=[1], replications=[0, 1], bin_width_minutes=60,
        comparison=True,
    )
    calculation.reference_plan_steps = reference
    samples = pl.DataFrame({
        "scenario": ["default"] * 5, "sensitivity_case": ["base"] * 5,
        "day_type": ["weekday"] * 5, "step": [1] * 5,
        "replication": [0, 0, 1, 0, 1],
        "source": ["model", "model", "model", "survey", "survey"],
        "activity": ["work", "work", "shop", "work", "work"],
        "duration": [0.5, 1.5, 0.5, 0.5, 0.5], "weight": [1., 3., 1., 1., 1.],
    })
    result = calculation.comparison_table(calculation.distribution_by_replication(samples))
    work = result.filter(pl.col("activity") == "work").sort("duration_bin_start")
    assert work["probability"].to_list() == pytest.approx([0.25, 0.75])
    assert work["probability_reference"].to_list() == pytest.approx([1.0, 0.0])
    assert work["gap_pp"].to_list() == pytest.approx([-75.0, 75.0])
    assert work["n_replications"].to_list() == [1, 1]
    shop = result.filter(pl.col("activity") == "shop")
    assert shop["probability_reference"].null_count() == shop.height
    assert set(shop["reference_status"]) == {"activity_unavailable"}
    reference.population_coverage = reference.population_coverage.with_columns(pl.lit("uncovered").alias("support"))
    unavailable = calculation.comparison_table(calculation.distribution_by_replication(samples))
    assert unavailable["probability_reference"].null_count() == unavailable.height
    assert set(unavailable["reference_status"]) == {"population_uncovered"}
    # Outer-zone gaps do not invalidate an inner-zone-only comparison.
    import pandas as pd
    reference.population_coverage = pl.DataFrame({
        "home_zone_id": ["inner", "outer"], "support": ["exact", "uncovered"], "n_persons": [3., 1.],
    })
    calculation.inner_transport_zones = SimpleNamespace(_get=lambda: pd.DataFrame({
        "transport_zone_id": ["inner", "outer"], "is_inner_zone": [True, False],
    }))
    inner = calculation.comparison_table(calculation.distribution_by_replication(samples))
    assert "population_uncovered" not in set(inner["reference_status"])
    assert "probability_std_reference" not in inner.columns
    assert "n_replications_reference" not in inner.columns


def test_activity_comparison_terminal_home_is_scoped_to_respondent_day():
    steps = pl.DataFrame({
        "scenario": ["default"] * 5, "sensitivity_case": ["base"] * 5,
        "day_type": ["weekday"] * 5, "step": [1] * 5, "replication": [0] * 5,
        "activity_seq_id": [1] * 5, "individual_id": [1, 1, 2, 2, 2], "day_id": [1] * 5,
        "seq_step_index": [1, 2, 1, 2, 3], "activity": ["work", "home", "home", "work", "home"],
        "duration_per_pers": [2., 12., 1., 2., 10.], "n_persons": [1.] * 5,
    }).lazy()
    result = _activity_duration_samples(steps, source="survey", respondent_days=True)
    assert result["activity"].to_list() == ["work", "home", "work"]
