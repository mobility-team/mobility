"""Candidate plan scoring and timing, run on every iteration by PlanUpdater."""

import numpy as np
import polars as pl
import pytest

from conftest import ACTIVITIES, CSPS, MODES
from mobility.trips.group_day_trips.plans.factored_plan_scoring import score_factored_sections
from mobility.trips.group_day_trips.plans.factored_plan_timing import time_factored_candidates
from mobility.trips.group_day_trips.plans.plan_ids import PLAN_KEY_COLS
from mobility.trips.group_day_trips.plans.plan_schedule_updater import PlanScheduleUpdater
from mobility.trips.group_day_trips.plans.plan_updater import PlanUpdater

RIGIDITY = {"work": 1.0, "shop": 0.0, "home": 0.0}


def test_compute_plan_steps_candidates_utility(benchmark, scoring_inputs):
    updater = PlanUpdater()
    candidates = scoring_inputs["candidates"]

    def run():
        return updater.compute_plan_steps_candidates_utility(
            candidates=candidates.lazy(),
            transport_costs=scoring_inputs["transport_costs"],
            destination_saturation=scoring_inputs["destination_saturation"],
            activity_dur=scoring_inputs["activity_dur"],
            transport_zones=scoring_inputs["transport_zones"],
            resolved_activity_parameters=scoring_inputs["resolved_activity_parameters"],
            min_activity_time_constant=1.0,
            allow_missing_costs_for_current_plans=False,
        ).collect()

    result = benchmark(run)
    assert result.height == candidates.height


def test_update_plan_timings(benchmark, plan_steps):
    timing_input = plan_steps.select(
        PLAN_KEY_COLS
        + [
            "seq_step_index",
            "activity",
            "departure_time",
            "arrival_time",
            "next_departure_time",
            "duration_per_pers",
            "time",
        ]
    ).with_columns(
        pl.col("departure_time", "arrival_time", "next_departure_time", "duration_per_pers").cast(pl.Float32),
        time=pl.col("time") * 1.2,
    )
    updater = PlanScheduleUpdater()

    def run():
        return updater.update_plan_timings(
            timing_input.lazy(),
            activity_time_rigidity_by_activity=RIGIDITY,
            enabled=True,
        ).collect()

    result = benchmark(run)
    assert result.height == timing_input.height


def make_factored_inputs(
    n_units: int = 2_000,
    n_physical: int = 5_000,
    plans_per_unit: int = 20,
    n_zones: int = 200,
    n_profiles: int = 4,
    seed: int = 0,
):
    """Shared physical plans, their members, and per-profile travel times."""
    rng = np.random.default_rng(seed)
    n_steps, n_schedules = 3, 5

    schedule_id = np.repeat(np.arange(1, n_schedules + 1), n_steps)
    departure = np.tile([8.0, 17.0, 18.0], n_schedules) + np.repeat(np.arange(n_schedules) * 0.25, n_steps)
    arrival = departure + 0.5
    next_departure = np.tile([17.0, 18.0, 24.0], n_schedules)
    schedule = pl.DataFrame(
        {
            "activity_seq_id": schedule_id,
            "time_seq_id": schedule_id,
            "seq_step_index": np.tile([1, 2, 3], n_schedules),
            "activity": np.tile(ACTIVITIES, n_schedules),
            "is_anchor": np.tile([True, False, True], n_schedules),
            "step_count": np.full(n_schedules * n_steps, n_steps),
            "departure_time": departure,
            "arrival_time": arrival,
            "next_departure_time": next_departure,
            "duration_per_pers": next_departure - arrival,
        }
    ).with_columns(
        pl.col("activity_seq_id", "time_seq_id").cast(pl.UInt32),
        pl.col("seq_step_index", "step_count").cast(pl.UInt8),
        pl.col("departure_time", "arrival_time", "next_departure_time", "duration_per_pers").cast(pl.Float32),
    )

    physical_id = np.arange(1, n_physical + 1)
    sequence = physical_id % n_schedules + 1
    home, work, shop = (rng.integers(1, n_zones + 1, n_physical) for _ in range(3))
    mode = rng.integers(0, len(MODES), n_physical)
    keys = pl.DataFrame(
        {
            "activity_seq_id": sequence,
            "time_seq_id": sequence,
            "dest_seq_id": physical_id,
            "mode_seq_id": mode + 1,
        }
    ).cast(pl.UInt32)
    legs = pl.DataFrame(
        {
            "dest_seq_id": np.repeat(physical_id, n_steps).astype(np.uint32),
            "seq_step_index": np.tile([1, 2, 3], n_physical).astype(np.uint8),
            "from": np.stack([home, work, shop], 1).ravel().astype(np.uint16),
            "to": np.stack([work, shop, home], 1).ravel().astype(np.uint16),
            "mode": np.array(MODES)[np.repeat(mode, n_steps)],
        }
    )
    physical = keys.join(legs, on="dest_seq_id").join(
        schedule.drop("is_anchor", "step_count"),
        on=["activity_seq_id", "time_seq_id", "seq_step_index"],
    )

    members = (
        pl.DataFrame(
            {
                "demand_group_id": np.repeat(np.arange(1, n_units + 1), plans_per_unit),
                "demand_subgroup_id": 0,
                "_i": rng.integers(0, n_physical, n_units * plans_per_unit),
            }
        )
        .cast({"demand_group_id": pl.UInt32, "demand_subgroup_id": pl.UInt32})
        .join(keys.with_row_index("_i").with_columns(pl.col("_i").cast(pl.Int64)), on="_i")
        .drop("_i")
        .unique()
    )
    contexts = (
        pl.DataFrame(
            {
                "demand_group_id": np.arange(1, n_units + 1),
                "demand_subgroup_id": 0,
                "utility_profile_id": np.arange(n_units) % n_profiles,
            }
        )
        .cast(pl.UInt32)
        .with_columns(
            country=pl.lit("fr"),
            csp=pl.when(pl.col("demand_group_id") % 2 == 0).then(pl.lit(CSPS[0])).otherwise(pl.lit(CSPS[1])),
        )
    )
    travel_times = (
        pl.DataFrame({"utility_profile_id": np.arange(n_profiles)})
        .cast(pl.UInt32)
        .join(physical.select("from", "to", "mode").unique(), how="cross")
        .with_columns(
            time=(pl.col("from").cast(pl.Float64) * 7 + pl.col("to") * 3 + pl.col("utility_profile_id")) % 50 / 60 + 0.1
        )
    )
    return schedule, physical, members, contexts, travel_times


@pytest.fixture(scope="module")
def factored_inputs():
    return make_factored_inputs()


@pytest.fixture(scope="module")
def factored_timings(factored_inputs):
    schedule, physical, members, contexts, travel_times = factored_inputs
    return time_factored_candidates(
        physical,
        members,
        contexts.select("demand_group_id", "demand_subgroup_id", "utility_profile_id"),
        travel_times,
        schedule,
        activity_time_rigidity_by_activity=RIGIDITY,
        enabled=True,
    )


def test_time_factored_candidates(benchmark, factored_inputs):
    schedule, physical, members, contexts, travel_times = factored_inputs
    profiles = contexts.select("demand_group_id", "demand_subgroup_id", "utility_profile_id")

    benchmark(
        time_factored_candidates,
        physical,
        members,
        profiles,
        travel_times,
        schedule,
        activity_time_rigidity_by_activity=RIGIDITY,
        enabled=True,
    )


def test_score_factored_sections(benchmark, factored_inputs, factored_timings):
    _, physical, members, contexts, travel_times = factored_inputs
    score_lookup = (
        members.join(contexts, on=["demand_group_id", "demand_subgroup_id"])
        .join(physical, on=["activity_seq_id", "time_seq_id", "dest_seq_id", "mode_seq_id"])
        .join(travel_times, on=["utility_profile_id", "from", "to", "mode"])
        .select("country", "csp", "utility_profile_id", "activity", "from", "to", "mode", "time")
        .unique()
        .with_columns(
            cost=pl.col("time") * 10,
            distance=pl.lit(1.0),
            is_feasible=pl.lit(True),
            _missing_cost_row=pl.lit(False),
            _invalid_cost_row=pl.lit(False),
            min_activity_time=pl.lit(0.5),
            activity_utility_scale=pl.lit(2.0),
        )
    )
    home_night = pl.DataFrame(
        {"country": ["fr", "fr"], "csp": CSPS, "mean_home_night_per_pers": [8.0, 9.0]}
    )

    benchmark(
        score_factored_sections,
        factored_timings,
        contexts,
        score_lookup,
        home_night,
        rigid_activities={"work"},
        value_of_time_stay_home=1.0,
        min_activity_time_constant=1.0,
    )
