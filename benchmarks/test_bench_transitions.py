"""Plan utilities, plan transitions and destination saturation, run at the end of every iteration."""

from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

from conftest import ACTIVITIES, CSPS
from mobility.trips.group_day_trips import BehaviorChangeScope
from mobility.trips.group_day_trips.plans.plan_ids import PLAN_KEY_COLS, add_plan_id
from mobility.trips.group_day_trips.plans.plan_updater import PlanUpdater

STAY_HOME_KEYS = ["activity_seq_id", "time_seq_id", "dest_seq_id", "mode_seq_id"]


@pytest.fixture(scope="module")
def possible_plan_steps(scoring_inputs):
    scored = PlanUpdater().compute_plan_steps_candidates_utility(
        candidates=scoring_inputs["candidates"].lazy(),
        transport_costs=scoring_inputs["transport_costs"],
        destination_saturation=scoring_inputs["destination_saturation"],
        activity_dur=scoring_inputs["activity_dur"],
        transport_zones=scoring_inputs["transport_zones"],
        resolved_activity_parameters=scoring_inputs["resolved_activity_parameters"],
        min_activity_time_constant=1.0,
        allow_missing_costs_for_current_plans=False,
    ).collect()
    scored = scored.with_columns(
        utility=pl.col("activity_utility_scale")
        * (pl.col("duration_per_pers") / pl.col("min_activity_time")).log().clip(0.0)
        - pl.col("cost")
    )
    return add_plan_id(scored, previous_index=None)


@pytest.fixture(scope="module")
def home_night():
    return pl.DataFrame({"country": "fr", "csp": CSPS, "mean_home_night_per_pers": [10.0, 11.0]})


@pytest.fixture(scope="module")
def stay_home_plan(possible_plan_steps, home_night):
    steps, _ = possible_plan_steps
    return (
        steps.select("demand_group_id", "demand_subgroup_id", "country", "csp")
        .unique()
        .with_columns(**{c: pl.lit(0, pl.UInt32) for c in STAY_HOME_KEYS})
        .join(home_night, on=["country", "csp"])
        .drop("country", "csp")
    )


@pytest.fixture(scope="module")
def plan_utility(possible_plan_steps, home_night, stay_home_plan):
    steps, index = possible_plan_steps
    utility, _ = PlanUpdater().get_possible_plan_utility(
        steps.lazy(),
        home_night,
        value_of_time_stay_home=1.0,
        stay_home_plan=stay_home_plan,
        min_activity_time_constant=1.0,
        plan_id_index=index,
    )
    return utility.collect()


@pytest.fixture(scope="module")
def current_plans(plan_utility):
    return (
        plan_utility.filter(pl.col("mode_seq_id") != 0)
        .group_by("demand_group_id", "demand_subgroup_id", maintain_order=True)
        .head(3)
        .select(PLAN_KEY_COLS + ["plan_id", "utility"])
        .with_columns(n_persons=pl.lit(10.0))
    )


def test_get_possible_plan_utility(benchmark, possible_plan_steps, home_night, stay_home_plan):
    steps, index = possible_plan_steps
    updater = PlanUpdater()

    def run():
        utility, _ = updater.get_possible_plan_utility(
            steps.lazy(),
            home_night,
            value_of_time_stay_home=1.0,
            stay_home_plan=stay_home_plan,
            min_activity_time_constant=1.0,
            plan_id_index=index,
        )
        return utility.collect()

    result = benchmark(run)
    assert result.height > 0


def test_get_transition_probabilities(benchmark, current_plans, plan_utility):
    updater = PlanUpdater()

    def run():
        return updater.get_transition_probabilities(
            current_plans,
            plan_utility.lazy(),
            pl.DataFrame(),
            BehaviorChangeScope.FULL_REPLANNING,
            transport_zones=None,
        )

    benchmark(run)


def test_apply_transitions(benchmark, current_plans, plan_utility):
    updater = PlanUpdater()
    probabilities = updater.get_transition_probabilities(
        current_plans,
        plan_utility.lazy(),
        pl.DataFrame(),
        BehaviorChangeScope.FULL_REPLANNING,
        transport_zones=None,
    )
    stay_home_plans = plan_utility.filter(pl.col("mode_seq_id") == 0).select(PLAN_KEY_COLS + ["plan_id", "utility"])

    def run():
        return updater.apply_transitions(
            current_plans,
            probabilities,
            3,
            min_plan_persons=0.5,
            include_events=False,
            stay_home_plans=stay_home_plans,
        )

    new_plans, _ = benchmark(run)
    assert new_plans.height > 0


def test_get_destination_saturation(benchmark, plan_steps):
    n_zones = 200
    saturation_parameters = {
        activity: SimpleNamespace(
            value_of_time=10.0,
            saturation_fun_beta=4.0,
            saturation_fun_ref_level=1.5,
            destination_soft_capacity_factor=1.25,
            destination_shadow_price_sensitivity_coefficient=0.1,
            destination_shadow_price_min_coefficient=-0.5,
            destination_sampling_overload_gamma=1.0,
            destination_sampling_min_attraction_factor=0.05,
        )
        for activity in ACTIVITIES
    }
    opportunities = pl.DataFrame(
        {
            "activity": np.repeat(ACTIVITIES, n_zones),
            "to": np.tile(np.arange(1, n_zones + 1), len(ACTIVITIES)).astype(np.int32),
            "opportunity_capacity": np.random.default_rng(1).uniform(10, 500, len(ACTIVITIES) * n_zones),
        }
    ).with_columns(pl.col("activity").cast(pl.Enum(ACTIVITIES)))
    current_plan_steps = plan_steps.select(
        "activity_seq_id", "activity", "to", duration=pl.col("duration_per_pers")
    )
    updater = PlanUpdater()

    benchmark(
        updater.get_destination_saturation,
        current_plan_steps,
        opportunities,
        saturation_parameters,
    )
