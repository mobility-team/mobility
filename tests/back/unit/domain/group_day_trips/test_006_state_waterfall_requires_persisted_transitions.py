import polars as pl
import pytest

from mobility.trips.group_day_trips.transitions.transition_metrics import (
    _build_iteration_totals, _calculate_state_waterfall, _format_outputs, _load_demand_group_keys, _METRIC_SPECS,
)
from mobility.trips.group_day_trips.transitions.transition_schema import TRANSITION_EVENT_SCHEMA


@pytest.mark.parametrize("categorical", [False, True])
def test_state_waterfall_reads_car_counts_from_values(categorical):
    groups = pl.DataFrame({
        "demand_group_id": [1, 2], "home_zone_id": [1, 1],
        "csp": ["worker", "worker"], "n_cars": ["2+", "0"],
        "n_persons": [1.0, 1.0],
    })
    if categorical:
        groups = groups.with_columns(pl.col("n_cars").cast(pl.Categorical))

    keys = _load_demand_group_keys(groups.lazy(), demand_group_ids=None)
    assert keys["n_cars"].to_list() == ["2+", "0"]


def test_state_waterfall_requires_persisted_transition_events():
    transitions = pl.DataFrame(schema=TRANSITION_EVENT_SCHEMA).lazy()

    with pytest.raises(ValueError, match="requires persisted transition events"):
        _calculate_state_waterfall(transitions, pl.DataFrame().lazy(), object(), "distance", 5, None)


def test_waterfall_totals_include_steps_where_everyone_stays_home():
    transitions = pl.DataFrame({
        "step": [1, 2], "mode_seq_id_to": [1, 0],
        "distance_to": [5.0, 0.0], "n_persons_moved": [2.0, 2.0],
    }).with_columns(pl.col("step").cast(pl.UInt32))
    totals = _build_iteration_totals(transitions, _METRIC_SPECS["distance"], total_population=2.0)
    assert totals["step"].to_list() == [0, 1, 2]
    assert totals["quantity_total"].to_list() == [0.0, 10.0, 0.0]
    assert totals["quantity_per_person"].to_list() == [0.0, 5.0, 0.0]


class _SimpleTable:
    """Small table wrapper with the `drop` method used by transport zones."""

    def __init__(self, rows):
        self.rows = rows

    def drop(self, *args, **kwargs):
        """Return rows without geometry, matching the transport-zones API."""
        return self.rows


class _SimpleTransportZones:
    """Minimal transport-zones object for state-waterfall tests."""

    class _StudyArea:
        def get(self):
            """Return local-admin-unit labels."""
            return _SimpleTable(
                [
                    {
                        "local_admin_unit_id": "100",
                        "local_admin_unit_name": "Test town",
                    }
                ]
            )
        _get = get

    study_area = _StudyArea()

    def get(self):
        """Return transport-zone to local-admin-unit links."""
        return _SimpleTable(
            [
                {
                    "transport_zone_id": "10",
                    "local_admin_unit_id": "100",
                }
            ]
        )
    _get = get


@pytest.mark.parametrize("car_value", [1, "2+"])
def test_state_waterfall_state_pair_uses_activity_time_destination_and_mode_sequences(car_value):
    transitions = pl.DataFrame(
        [
            {
                "iteration": 1,
                "demand_group_id": 1,
                "activity_seq_id": 11,
                "time_seq_id": 21,
                "dest_seq_id": 31,
                "mode_seq_id": 41,
                "activity_seq_id_trans": 12,
                "time_seq_id_trans": 22,
                "dest_seq_id_trans": 32,
                "mode_seq_id_trans": 42,
                "n_persons_moved": 3.0,
                "utility_prev_from": 1.0,
                "utility_prev_to": 2.0,
                "utility_from": 1.5,
                "utility_to": 2.5,
                "tau_transition": 0.0,
                "q_transition": 1.0,
                "adjustment_factor": 1.0,
                "is_self_transition": False,
                "trip_count_from": 1.0,
                "activity_time_from": 10.0,
                "travel_time_from": 1.0,
                "distance_from": 5.0,
                "steps_from": "#1 | to: 10 | activity: work | mode: car | dist_km: 5.0 | time_h: 1.0",
                "trip_count_to": 1.0,
                "activity_time_to": 9.5,
                "travel_time_to": 1.2,
                "distance_to": 7.0,
                "steps_to": "#1 | to: 10 | activity: work | mode: car | dist_km: 7.0 | time_h: 1.2",
            }
        ],
        schema=TRANSITION_EVENT_SCHEMA,
    )
    demand_groups = pl.DataFrame(
        [
            {
                "demand_group_id": 1,
                "home_zone_id": 10,
                "csp": "worker",
                "n_cars": car_value,
                "n_persons": 3.0,
            }
        ]
    )
    if isinstance(car_value, str):
        demand_groups = demand_groups.with_columns(pl.col("n_cars").cast(pl.Categorical))

    totals, pairs, _ = _calculate_state_waterfall(
        transitions.lazy(), demand_groups.lazy(), _SimpleTransportZones(), "distance", 5, None,
    )
    _, state_pairs = _format_outputs(totals, pairs, _METRIC_SPECS["distance"])

    assert state_pairs["state_pair"].to_list() == ["dg1-a11-t21-d31-mo41 -> dg1-a12-t22-d32-mo42"]
