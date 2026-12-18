"""Synthetic inputs for the group day trips benchmarks.

The benchmarks call the per-iteration computations of the group day trips
model directly, with inputs built in memory: they need no R, no network and
no downloaded data.
"""

from types import SimpleNamespace

import numpy as np
import pandas as pd
import polars as pl
import pytest

MODES = ["car", "walk", "bike"]
ACTIVITIES = ["work", "shop", "home"]
CSPS = ["worker", "retired"]
COUNTRY = "fr"


def make_plan_steps(n_groups: int, plans_per_group: int, n_zones: int, seed: int = 0) -> pl.DataFrame:
    """Three-step home-work-shop-home plans for every demand group."""
    rng = np.random.default_rng(seed)
    n_plans = n_groups * plans_per_group
    n_steps = 3

    group = np.repeat(np.arange(1, n_groups + 1), plans_per_group)
    plan = np.tile(np.arange(1, plans_per_group + 1), n_groups)
    home = rng.integers(1, n_zones + 1, n_groups)[group - 1]
    work = rng.integers(1, n_zones + 1, n_plans)
    shop = rng.integers(1, n_zones + 1, n_plans)
    mode = rng.integers(0, len(MODES), n_plans)

    def per_step(values):
        return np.repeat(values, n_steps)

    departure = np.tile([8.0, 17.0, 18.0], n_plans) + rng.uniform(-0.5, 0.5, n_plans * n_steps)
    travel_time = rng.uniform(0.1, 0.8, n_plans * n_steps)
    next_departure = np.tile([17.0, 18.0, 32.0], n_plans)

    return pl.DataFrame(
        {
            "demand_group_id": per_step(group).astype(np.uint32),
            "demand_subgroup_id": np.zeros(n_plans * n_steps, np.uint32),
            "country": COUNTRY,
            "csp": np.array(CSPS)[per_step(group) % 2],
            "activity_seq_id": per_step(plan % 5 + 1).astype(np.uint32),
            "time_seq_id": per_step(plan % 5 + 1).astype(np.uint32),
            "dest_seq_id": per_step(plan).astype(np.uint32),
            "mode_seq_id": per_step(mode + 1).astype(np.uint32),
            "seq_step_index": np.tile([1, 2, 3], n_plans).astype(np.uint8),
            "activity": np.tile(ACTIVITIES, n_plans),
            "from": np.stack([home, work, shop], 1).ravel().astype(np.int32),
            "to": np.stack([work, shop, home], 1).ravel().astype(np.int32),
            "mode": np.array(MODES)[per_step(mode)],
            "departure_time": departure,
            "arrival_time": departure + travel_time,
            "next_departure_time": next_departure,
            "duration_per_pers": next_departure - (departure + travel_time),
            "time": travel_time,
            "iteration": np.ones(n_plans * n_steps, np.uint16),
            "first_seen_iteration": None,
            "last_seen_iteration": None,
            "last_active_iteration": None,
        }
    ).with_columns(
        pl.col("first_seen_iteration", "last_seen_iteration", "last_active_iteration").cast(pl.UInt16)
    )


class StubTransportCosts:
    """Serves a fixed OD x mode cost table, like TransportCosts does."""

    def __init__(self, mode_costs: pl.DataFrame):
        self.modes = [SimpleNamespace(inputs={"parameters": SimpleNamespace(name=m)}) for m in MODES]
        self._mode_costs = mode_costs

    def get_costs_by_od_and_mode(self, columns, detail_distances=False):
        return self._mode_costs


def make_scoring_inputs(n_groups: int, plans_per_group: int, n_zones: int, seed: int = 0) -> dict:
    rng = np.random.default_rng(seed + 2)
    steps = make_plan_steps(n_groups, plans_per_group, n_zones, seed)

    zones = np.arange(1, n_zones + 1)
    origin, destination = np.meshgrid(zones, zones, indexing="ij")
    od = pl.DataFrame({"from": origin.ravel().astype(np.int32), "to": destination.ravel().astype(np.int32)})
    mode_costs = pl.concat(
        [
            od.with_columns(
                mode=pl.lit(mode),
                cost=1.0 + i + pl.Series(rng.uniform(0, 3, od.height)),
                distance=pl.Series(rng.uniform(0, 20, od.height)),
                time=pl.Series(rng.uniform(0.05, 1, od.height)),
            )
            for i, mode in enumerate(MODES)
        ]
    )

    zones_pd = pd.DataFrame({"transport_zone_id": zones, "country": COUNTRY})
    transport_zones = SimpleNamespace(get=lambda: zones_pd, _get=lambda: zones_pd)

    activity_enum = pl.Enum(ACTIVITIES)
    activity_dur = pl.DataFrame(
        {
            "country": COUNTRY,
            "csp": np.repeat(CSPS, len(ACTIVITIES)),
            "activity": ACTIVITIES * len(CSPS),
            "mean_duration_per_pers": [8.0, 1.0, 10.0] * len(CSPS),
        }
    ).with_columns(pl.col("activity").cast(activity_enum))
    saturation = pl.DataFrame(
        {
            "to": np.tile(zones, len(ACTIVITIES)).astype(np.int32),
            "activity": np.repeat(ACTIVITIES, n_zones),
            "k_saturation_utility": 1.0,
        }
    ).with_columns(pl.col("activity").cast(activity_enum))
    resolved = {
        a: SimpleNamespace(value_of_time=1.0, country_value_coefficients={COUNTRY: 1.0})
        for a in ACTIVITIES
    }

    return {
        "candidates": steps.with_columns(pl.col("mode").cast(pl.Enum(MODES + ["stay_home"]))),
        "transport_costs": StubTransportCosts(mode_costs),
        "destination_saturation": saturation,
        "activity_dur": activity_dur,
        "transport_zones": transport_zones,
        "resolved_activity_parameters": resolved,
    }


@pytest.fixture(scope="session")
def plan_steps() -> pl.DataFrame:
    return make_plan_steps(n_groups=1_000, plans_per_group=20, n_zones=200)


@pytest.fixture(scope="session")
def scoring_inputs() -> dict:
    return make_scoring_inputs(n_groups=1_000, plans_per_group=20, n_zones=200)
