"""Destination sampling, run once per utility profile on every iteration."""

from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

from mobility.trips.group_day_trips import GroupDayTripsParameters
from mobility.trips.group_day_trips.plans.destination_sequences import DestinationSequences

ACTIVITY_NAMES = ["work", "shop", "leisure", "home"]
SEQUENCE_PATTERNS = [
    # (activity, is_anchor, departure_time, arrival_time, next_departure_time)
    [("work", True, 8, 8.5, 17), ("shop", False, 17, 17.3, 18), ("home", True, 18, 18.4, 32)],
    [("leisure", False, 14, 14.3, 16), ("home", True, 16, 16.3, 32)],
]


def make_destination_inputs(n_zones: int, n_sequences: int, seed: int = 0):
    rng = np.random.default_rng(seed)
    zones = np.arange(1, n_zones + 1)
    xy = rng.uniform(0, 30, (n_zones, 2))
    distance = np.sqrt(((xy[:, None] - xy[None]) ** 2).sum(-1))
    origin, destination = np.meshgrid(zones, zones, indexing="ij")
    costs = pl.DataFrame(
        {
            "from": origin.ravel().astype(np.uint16),
            "to": destination.ravel().astype(np.uint16),
            "cost": (0.5 + 0.2 * distance).ravel(),
        }
    )

    opportunity_activities = ["work", "shop", "leisure"]
    opportunities = pl.DataFrame(
        {
            "to": np.repeat(zones, len(opportunity_activities)).astype(np.uint16),
            "activity": opportunity_activities * n_zones,
            "opportunity_capacity": rng.uniform(10, 1000, len(opportunity_activities) * n_zones),
            "k_saturation_utility": 1.0,
        }
    )

    rows = [
        (int(home), seq, 1, activity, anchor, index, len(SEQUENCE_PATTERNS[seq % 2]), float(dep), float(arr), float(nxt))
        for home in zones
        for seq in range(1, n_sequences + 1)
        for index, (activity, anchor, dep, arr, nxt) in enumerate(SEQUENCE_PATTERNS[seq % 2], 1)
    ]
    sequences = pl.DataFrame(
        rows,
        orient="row",
        schema={
            "home_zone_id": pl.UInt16,
            "activity_seq_id": pl.UInt32,
            "time_seq_id": pl.UInt32,
            "activity": pl.Utf8,
            "is_anchor": pl.Boolean,
            "seq_step_index": pl.UInt8,
            "step_count": pl.UInt8,
            "departure_time": pl.Float64,
            "arrival_time": pl.Float64,
            "next_departure_time": pl.Float64,
        },
    )
    return costs, opportunities, sequences


@pytest.mark.parametrize("n_zones", [50, 150])
def test_destination_sampling_radiation(benchmark, n_zones):
    costs, opportunities, sequences = make_destination_inputs(n_zones=n_zones, n_sequences=10)
    parameters = GroupDayTripsParameters()
    activities = [SimpleNamespace(name=name) for name in ACTIVITY_NAMES]
    asset = DestinationSequences(
        is_weekday=True,
        iteration=1,
        activities=activities,
        resolved_activity_parameters={},
        parameters=parameters,
    )
    # Set after construction: the constructor hashes its inputs and only accepts real parameter objects.
    asset.resolved_activity_parameters = {
        name: SimpleNamespace(radiation_lambda=0.99985) for name in ACTIVITY_NAMES
    }

    result = benchmark(
        asset._run_for_utility_profile,
        activities,
        None,
        opportunities,
        sequences,
        costs,
        parameters,
        42,
    )
    assert result.height > 0
