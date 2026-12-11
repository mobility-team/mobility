from batch_test_support import resolve_for_test
from types import SimpleNamespace

import pandas as pd
import polars as pl
import pytest

from mobility.reports.theme import MOBILITY_COLORS
from mobility.trips.group_day_trips.results.mode_style import _mode_label_color_map
from mobility.trips.group_day_trips.evaluation.iteration_metrics import (
    IterationMetricsBuilder,
    IterationMetricsHistory,
)
from mobility.trips.group_day_trips.evaluation.calibration_plan_steps import to_calibration_plan_steps
from mobility.trips.group_day_trips.evaluation.model_entropy import ModelEntropy
from mobility.trips.group_day_trips.evaluation.model_loss import ModelLoss
from mobility.trips.group_day_trips.evaluation.model_trip_count_loss import (
    ModelTripCountLoss,
    build_trip_count_distribution,
)
from mobility.trips.group_day_trips.evaluation.routing_evaluation import RoutingEvaluation
from mobility.trips.group_day_trips.evaluation.travel_costs_evaluation import (
    TravelCostsEvaluation,
)
from mobility.trips.group_day_trips.evaluation.trip_pattern_distribution import (
    build_trip_pattern_distribution,
)


class _FrameAsset:
    def __init__(self, frame: pl.DataFrame, *, lazy: bool = True):
        self.frame = frame
        self.lazy = lazy

    def get(self):
        return self.frame.lazy() if self.lazy else self.frame
    _get = get


def test_travel_costs_plot_uses_report_style_and_mode_colors(monkeypatch, tmp_path):
    class FakeFigure:
        def update_layout(self, **kwargs):
            seen.setdefault("layout_updates", []).append(kwargs)
            return self

        def update_xaxes(self, **kwargs):
            seen["xaxes"] = kwargs
            return self

        def update_yaxes(self, **kwargs):
            seen["yaxes"] = kwargs
            return self

    def fake_scatter(data_frame, **kwargs):
        seen["scatter_frame"] = data_frame
        seen["scatter_kwargs"] = kwargs
        return FakeFigure()

    seen = {}
    evaluator = TravelCostsEvaluation()
    monkeypatch.setattr(
        evaluator,
        "convert_to_dataframe",
        lambda _ref_costs: pl.DataFrame(
            {
                "ref_index": [0, 1],
                "origin": ["A", "A"],
                "destination": ["B", "B"],
                "from": ["z1", "z1"],
                "to": ["z2", "z2"],
                "mode": ["car", "bicycle"],
                "time": [0.4, 0.8],
                "distance": [9.0, 7.5],
            }
        ),
    )
    monkeypatch.setattr(evaluator, "join_transport_zone_ids", lambda frame, _zones: frame)
    monkeypatch.setattr(
        "mobility.trips.group_day_trips.evaluation.travel_costs_evaluation.px.scatter",
        fake_scatter,
    )

    output_path = tmp_path / "travel-costs.svg"
    from mobility.trips.group_day_trips.evaluation.travel_costs_evaluation import _save_travel_costs_svg
    costs = pl.DataFrame({"from": ["z1", "z1"], "to": ["z2", "z2"], "mode": ["car", "bicycle"],
                          "time": [0.5, 0.75], "distance": [10.0, 8.0]})
    comparison = evaluator.compare([], costs, pd.DataFrame())
    evaluator.build_plot(comparison, variable="time")
    _save_travel_costs_svg(comparison, variable="time", output_path=output_path, width=760, height=560)

    assert comparison.height == 2
    assert output_path.exists()
    assert seen["scatter_kwargs"]["color"] == "mode"
    assert seen["scatter_kwargs"]["color_discrete_map"] == {
        "car": "#4D4D4D",
        "bicycle": "#0B5A66",
    }
    assert any(update.get("paper_bgcolor") == MOBILITY_COLORS["background"] for update in seen["layout_updates"])
    assert any(update.get("plot_bgcolor") == MOBILITY_COLORS["background"] for update in seen["layout_updates"])
    assert seen["xaxes"]["title_text"] == "Reference travel time (h)"
    assert seen["xaxes"]["showgrid"] is False
    assert seen["yaxes"]["title_text"] == "Model travel time (h)"
    assert seen["yaxes"]["gridcolor"] == MOBILITY_COLORS["grid"]


def test_mode_color_map_uses_report_mode_palette():
    colors = _mode_label_color_map(
        [
            "Car",
            "Carpool",
            "Car / public transport / walk",
            "Bicycle / public transport / walk",
            "Walk / public transport / walk",
            "Bicycle",
            "Walk",
        ]
    )

    assert colors == {
        "Car": "#4D4D4D",
        "Carpool": "#8C8C8C",
        "Car / public transport / walk": "#EF4B3E",
        "Bicycle / public transport / walk": "#D7191C",
        "Walk / public transport / walk": "#F06A5A",
        "Bicycle": "#0B5A66",
        "Walk": "#5F7F73",
    }


def test_calibration_plan_steps_keep_stay_home_as_a_distribution_state():
    raw_plan_steps = pl.DataFrame(
        {
            "activity_seq_id": [1, 0],
            "activity": ["work", "home"],
            "mode": ["car", "stay_home"],
            "distance": [10.0, 0.0],
            "time": [0.5, 0.0],
            "n_persons": [2.0, 3.0],
        }
    ).with_columns(
        activity=pl.col("activity").cast(pl.Enum(["home", "work"])),
        mode=pl.col("mode").cast(pl.Enum(["car", "stay_home"])),
    )

    calibration_steps = to_calibration_plan_steps(raw_plan_steps.lazy()).collect()

    assert calibration_steps.sort("mode").to_dict(as_series=False) == {
        "activity": ["work", "stay_home"],
        "distance_bin": ["[10, 20)", "stay_home"],
        "time_bin": ["[30, 45)", "stay_home"],
        "mode": ["car", "stay_home"],
        "distance": [10.0, 0.0],
        "time": [0.5, 0.0],
        "n_persons": [2.0, 3.0],
    }


def test_model_loss_summary_history_and_validation():
    expected = pl.DataFrame(
        {
            "activity": ["work", "shop"],
            "distance_bin": ["(1, 5]", "(0, 1]"],
            "time_bin": ["[60, 1000000000)", "[60, 1000000000)"],
            "mode": ["car", "walk"],
            "distance": [10.0, 1.0],
            "time": [2.0, 1.0],
            "n_persons": [2.0, 1.0],
        }
    )
    observed = pl.DataFrame(
        {
            "activity": ["work", "shop"],
            "distance_bin": ["(1, 5]", "(0, 1]"],
            "time_bin": ["[60, 1000000000)", "[60, 1000000000)"],
            "mode": ["car", "walk"],
            "distance": [8.0, 1.0],
            "time": [1.5, 2.0],
            "n_persons": [3.0, 1.0],
        }
    )
    history_store = IterationMetricsHistory(
        pl.DataFrame(
            {
                "step": [1],
                "total_loss": [0.3],
                "trip_count_loss": [0.08],
                "activity_loss": [0.04],
                "distance_bin_loss": [0.05],
                "time_bin_loss": [0.06],
                "mode_loss": [0.07],
                "observed_entropy": [0.7],
                "mean_utility": [1.0],
                "mean_trip_count": [2.0],
                "mean_travel_time": [1.5],
                "mean_travel_distance": [12.0],
            }
        ).lazy()
    )
    loss = ModelLoss(
        expected_plan_steps=_FrameAsset(expected),
        observed_plan_steps=_FrameAsset(observed),
        history=history_store,
    )

    summary = loss.summary()
    history = loss.history()
    history_row = loss.history_row(iteration=2, plan_steps=observed.lazy())

    assert summary.height == 1
    assert summary["total_loss"].unique().item() > 0.0
    assert history.columns == [
        "step",
        "total_loss",
        "trip_count_loss",
        "activity_loss",
        "distance_bin_loss",
        "time_bin_loss",
        "mode_loss",
    ]
    assert history_row["total_loss"] > 0.0
    assert history_row["activity_loss"] >= 0.0
    assert history_row["distance_bin_loss"] >= 0.0
    assert history_row["time_bin_loss"] >= 0.0
    assert history_row["mode_loss"] >= 0.0

    with pytest.raises(ValueError, match="ModelLoss expects canonical calibration plan steps"):
        loss.comparison(
            plan_steps=pl.DataFrame(
                {
                    "activity": ["work"],
                    "distance": [10.0],
                    "time": [2.0],
                    "n_persons": [1.0],
                }
            ).lazy()
        )


def test_model_loss_is_based_on_distribution_shares_not_global_scale():
    expected = pl.DataFrame(
        {
            "activity": ["work", "shop", "stay_home"],
            "distance_bin": ["(1, 5]", "(0, 1]", "stay_home"],
            "time_bin": ["[60, 1000000000)", "[60, 1000000000)", "stay_home"],
            "mode": ["car", "walk", "stay_home"],
            "distance": [10.0, 1.0, 0.0],
            "time": [2.0, 1.0, 0.0],
            "n_persons": [2.0, 1.0, 1.0],
        }
    )
    observed = pl.DataFrame(
        {
            "activity": ["work", "shop", "stay_home"],
            "distance_bin": ["(1, 5]", "(0, 1]", "stay_home"],
            "time_bin": ["[60, 1000000000)", "[60, 1000000000)", "stay_home"],
            "mode": ["car", "walk", "stay_home"],
            "distance": [10.0, 1.0, 0.0],
            "time": [2.0, 1.0, 0.0],
            "n_persons": [1.0, 2.0, 1.0],
        }
    )

    scaled_expected = expected.with_columns(n_persons=pl.col("n_persons") * 10.0)
    scaled_observed = observed.with_columns(n_persons=pl.col("n_persons") * 10.0)

    loss = ModelLoss(expected_plan_steps=_FrameAsset(expected))
    scaled_loss = ModelLoss(expected_plan_steps=_FrameAsset(scaled_expected))

    assert loss.total_loss(plan_steps=observed.lazy()) == pytest.approx(
        scaled_loss.total_loss(plan_steps=scaled_observed.lazy())
    )


def test_model_loss_ignores_stay_home_when_comparing_trip_distributions():
    """Stay-home is a person state, not a trip class in the trip-count loss."""
    expected = pl.DataFrame(
        {
            "activity": ["work"],
            "distance_bin": ["(1, 5]"],
            "time_bin": ["[60, 1000000000)"],
            "mode": ["car"],
            "distance": [10.0],
            "time": [2.0],
            "n_persons": [2.0],
        }
    )
    observed = pl.DataFrame(
        {
            "activity": ["work", "stay_home"],
            "distance_bin": ["(1, 5]", "stay_home"],
            "time_bin": ["[60, 1000000000)", "stay_home"],
            "mode": ["car", "stay_home"],
            "distance": [10.0, 0.0],
            "time": [2.0, 0.0],
            "n_persons": [2.0, 3.0],
        }
    )

    comparison = ModelLoss(expected_plan_steps=_FrameAsset(expected)).comparison(plan_steps=observed.lazy())

    assert comparison["activity"].to_list() == ["work"]
    assert comparison["observed_total"].to_list() == pytest.approx([2.0])
    assert comparison["expected_total"].to_list() == pytest.approx([2.0])


def test_model_trip_count_loss_uses_cleaned_survey_steps_and_immobility():
    """The zero-trip mass comes from survey immobility, not calibration step rows."""
    expected_mobile_steps = pl.DataFrame(
        {
            "country": ["fr", "fr", "fr", "fr", "fr", "fr"],
            "home_zone_id": ["z1", "z1", "z2", "z2", "z2", "z2"],
            "city_category": ["dense", "dense", "dense", "dense", "dense", "dense"],
            "csp": ["A", "A", "A", "A", "A", "A"],
            "n_cars": [1, 1, 1, 1, 1, 1],
            "activity_seq_id": [1, 1, 2, 2, 2, 2],
            "time_seq_id": [10, 10, 20, 20, 20, 20],
            "seq_step_index": [1, 2, 1, 2, 3, 4],
            "n_persons": [10.0, 10.0, 5.0, 5.0, 5.0, 5.0],
        }
    )
    survey = SimpleNamespace(
        inputs={"parameters": SimpleNamespace(country="fr")},
        get=lambda: {
            "p_immobility": pd.DataFrame(
                {"immobility_weekday": [0.2], "immobility_weekend": [0.3]},
                index=pd.Index(["A"], name="csp"),
            )
        },
     _get=lambda: {
            "p_immobility": pd.DataFrame(
                {"immobility_weekday": [0.2], "immobility_weekend": [0.3]},
                index=pd.Index(["A"], name="csp"),
            )
        })
    observed_steps = pl.DataFrame(
        {
            "demand_group_id": [1, 1, 2],
            "activity_seq_id": [1, 1, 0],
            "time_seq_id": [10, 10, 0],
            "dest_seq_id": [10, 10, 0],
            "mode_seq_id": [10, 10, 0],
            "seq_step_index": [1, 2, 0],
            "n_persons": [2.0, 2.0, 3.0],
        }
    )

    distribution = build_trip_count_distribution(
        expected_mobile_steps.lazy(),
        immobility_probabilities=pl.DataFrame({"country": ["fr"], "csp": ["A"], "p_immobility": [0.2]}),
    )
    loss = ModelTripCountLoss(
        expected_plan_steps=expected_mobile_steps.lazy(),
        surveys=[survey],
        is_weekday=True,
        observed_plan_steps=observed_steps.lazy(),
    )

    expected_by_bin = dict(zip(distribution["trip_count_bin"], distribution["n_persons"]))
    comparison = loss.comparison()

    assert expected_by_bin["0"] == pytest.approx(3.0)
    assert expected_by_bin["2"] == pytest.approx(8.0)
    assert expected_by_bin["4"] == pytest.approx(4.0)
    assert comparison["expected_total"].max() == pytest.approx(15.0)
    assert comparison["observed_total"].max() == pytest.approx(5.0)
    assert loss.total_loss() >= 0.0


def test_model_entropy_and_trip_pattern_distribution_cover_mobile_and_stay_home_patterns():
    raw_plan_steps = pl.DataFrame(
        {
            "demand_group_id": [1, 1, 2],
            "activity_seq_id": [1, 1, 0],
            "time_seq_id": [1, 1, 0],
            "seq_step_index": [1, 2, 0],
            "activity": ["work", "shop", "home"],
            "distance": [2.0, 0.5, 0.0],
            "mode": ["car", "walk", "stay_home"],
            "n_persons": [2.0, 2.0, 1.0],
        }
    )
    distribution = build_trip_pattern_distribution(raw_plan_steps.lazy())
    expected_distribution = pl.DataFrame(
        {
            "trip_pattern": distribution["trip_pattern"].to_list(),
            "n_persons": [1.0, 2.0],
            "probability": [1.0 / 3.0, 2.0 / 3.0],
        }
    )
    observed_distribution = pl.DataFrame(
        {
            "trip_pattern": distribution["trip_pattern"].to_list(),
            "n_persons": [2.0, 1.0],
            "probability": [2.0 / 3.0, 1.0 / 3.0],
        }
    )
    history_store = IterationMetricsHistory(
        pl.DataFrame(
            {
                "step": [1],
                "total_loss": [0.3],
                "trip_count_loss": [0.08],
                "activity_loss": [0.04],
                "distance_bin_loss": [0.05],
                "time_bin_loss": [0.06],
                "mode_loss": [0.07],
                "observed_entropy": [0.7],
                "mean_utility": [1.0],
                "mean_trip_count": [2.0],
                "mean_travel_time": [1.5],
                "mean_travel_distance": [12.0],
            }
        ).lazy()
    )
    entropy = ModelEntropy(
        expected_plan_steps=_FrameAsset(expected_distribution),
        observed_plan_steps=_FrameAsset(observed_distribution),
        history=history_store,
    )

    comparison = entropy.comparison()
    summary = entropy.summary(plan_steps=raw_plan_steps.lazy())
    history = entropy.history()
    history_row = entropy.history_row(iteration=2, plan_steps=raw_plan_steps.lazy())

    assert set(distribution["trip_pattern"].to_list()) == {"stay_home", distribution["trip_pattern"][0]}
    assert distribution["probability"].sum() == pytest.approx(1.0)
    assert comparison.height == 2
    assert set(summary.columns) == {"observed_entropy", "expected_entropy", "entropy_gap"}
    assert history.columns == ["step", "observed_entropy"]
    assert history_row["step"] == 2
    assert history_row["observed_entropy"] >= 0.0


def test_iteration_metrics_builder_rebuilds_history_and_run_diagnostics_exposes_views():
    class FakeLoss:
        def history_row(self, *, iteration, plan_steps):
            return {
                "step": iteration,
                "total_loss": float(iteration),
                "activity_loss": 0.1,
                "distance_bin_loss": 0.2,
                "time_bin_loss": 0.3,
                "mode_loss": 0.4,
            }

    class FakeTripCountLoss:
        def history_row(self, *, iteration, plan_steps):
            return {
                "step": iteration,
                "trip_count_loss": 0.5,
            }

    class FakeEntropy:
        def history_row(self, *, iteration, plan_steps):
            return {
                "step": iteration,
                "observed_entropy": float(iteration) / 10.0,
            }

    current_plans = pl.DataFrame({"utility": [1.0, 3.0], "n_persons": [1.0, 3.0]})
    current_plan_steps = pl.DataFrame(
        {
            "activity_seq_id": [1, 0],
            "time": [1.0, 0.0],
            "distance": [10.0, 0.0],
            "n_persons": [2.0, 2.0],
            "activity": ["work", "home"],
            "mode": ["car", "stay_home"],
        }
    )
    builder = IterationMetricsBuilder(
        model_loss=FakeLoss(),
        model_trip_count_loss=FakeTripCountLoss(),
        model_entropy=FakeEntropy(),
    )

    row = builder.history_row(
        iteration=2,
        current_plans=current_plans,
        current_plan_steps=current_plan_steps,
        destination_saturation=pl.DataFrame(
            {
                "opportunity_occupation": [100.0, 80.0],
                "opportunity_capacity": [50.0, 100.0],
                "destination_soft_capacity_factor": [1.25, 1.25],
            }
        ),
    )

    history_store = IterationMetricsHistory(IterationMetricsHistory.from_records([row]).lazy())
    assert row["total_loss"] == pytest.approx(2.5)
    assert row["trip_count_loss"] == pytest.approx(0.5)
    assert row["mean_utility"] == pytest.approx(2.5)
    assert row["mean_trip_count"] == pytest.approx(0.5)
    assert row["mean_travel_time"] == pytest.approx(0.5)
    assert row["mean_travel_distance"] == pytest.approx(5.0)
    assert row["excess_occupation_share"] == pytest.approx((100.0 - 62.5) / 180.0)
    assert resolve_for_test(history_store)["step"].to_list() == [2]


def test_waterfall_keeps_categorical_car_ownership_labels():
    from mobility.trips.group_day_trips.transitions.transition_metrics import _load_demand_group_keys

    groups = pl.DataFrame({
        "demand_group_id": [1, 2], "home_zone_id": [1, 1],
        "csp": ["a", "a"], "n_cars": ["1", "2+"], "n_persons": [1.0, 1.0],
    }).with_columns(pl.col("n_cars").cast(pl.Categorical)).lazy()
    assert _load_demand_group_keys(groups, None)["n_cars"].to_list() == ["1", "2+"]


def test_routing_path_requests_use_isolated_temporary_files(monkeypatch, tmp_path):
    from pathlib import Path
    from mobility.trips.group_day_trips.evaluation import routing_evaluation

    outputs = []

    class FakeScript:
        def __init__(self, path):
            pass

        def run(self, args):
            output = Path(args[-1])
            outputs.append(output)
            pl.DataFrame({"value": [len(outputs)]}).write_parquet(output)

    monkeypatch.setattr(routing_evaluation, "RScriptRunner", FakeScript)
    evaluator = RoutingEvaluation(SimpleNamespace())
    graph = SimpleNamespace(cache_path=tmp_path / "graph")
    routes = pl.DataFrame({"vertex_id": [1], "vertex_id_to": [2]})

    first = evaluator.run_cpprouting_get_path_pair(routes, graph)
    second = evaluator.run_cpprouting_get_path_pair(routes, graph)

    assert first["value"].to_list() == [1]
    assert second["value"].to_list() == [2]
    assert outputs[0] != outputs[1]
    assert all(not output.exists() for output in outputs)
