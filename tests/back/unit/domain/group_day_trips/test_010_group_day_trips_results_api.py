from batch_test_support import resolve_for_test
from batch_test_support import batch_for_model
import os
from pathlib import Path
from types import SimpleNamespace

import geopandas as gpd
import pandas as pd
from plotly.basedatatypes import BaseFigure
import plotly.graph_objects as go
import polars as pl
from mobility.runtime.assets.resolver import asset_resolution_context
from polars.testing import assert_frame_equal
import pytest
from shapely.geometry import Polygon

from mobility.reports import TransportZoneMaps
from mobility.runtime import Scenario
from mobility.runtime.parameter_values import SensitivityCase, SensitivityValue
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.graph import asset_graph_key, build_asset_graph
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.transport.costs.parameters.generalized_cost_parameters import GeneralizedCostParameters
from mobility.transport.costs.path.path_generalized_cost import PathGeneralizedCost
from mobility.runtime.assets.resolver import AssetResolver
from mobility.surveys.mobility_survey import MobilitySurveyParameters
from mobility.trips.group_day_trips.core.group_day_trips import PopulationGroupDayTrips
from mobility.trips.group_day_trips.core.parameters import GroupDayTripsParameters
import mobility.trips.group_day_trips.core.group_day_trips as group_day_trips
from mobility.trips.group_day_trips.results.results import GroupDayTripsResultPlanner
from mobility.trips.group_day_trips.results.metrics import GroupDayTripsResultMetrics
from mobility.trips.group_day_trips.results.assets.metric import Metric
from mobility.trips.group_day_trips.results.assets.survey_time_diagnostics import ActivityTimeSeries, ActivityDurationDistribution
from mobility.trips.group_day_trips.results.result_table import ResultTable
from mobility.trips.group_day_trips.results.simulation_runner import SimulationRunner
from mobility.trips.group_day_trips.sensitivity import GroupDayTripsSensitivityAnalysis
from mobility.trips.group_day_trips.results.plots import (
    plot_metric_by_zone,
    plot_metric_grid_by_zone,
)
from batch_test_support import output_templates as day_trip_outputs


@pytest.fixture
def plotly_svg_writer(monkeypatch):
    """Keep export and figure checks independent of the Chrome renderer."""
    calls = []

    def write_image(figure, path, **kwargs):
        calls.append((figure, Path(path)))
        Path(path).write_text('<svg xmlns="http://www.w3.org/2000/svg"></svg>', encoding="utf-8")

    monkeypatch.setattr(BaseFigure, "write_image", write_image)
    return calls


class _Results(GroupDayTripsResultPlanner):
    """Test adapter for exercising the internal result planner directly."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        from mobility.trips.group_day_trips.core.parameters import GroupDayTripsParameters, GroupDayTripsRunParameters
        self.parameters = GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=self.n_replications))
        self.tables = self._table_builder
        self.metrics = self._metric_builder
        self.diagnostics = self.tables

    def get_all(self, **requests):
        return self._execute_requests(requests)

    def _validate_model_scope(self):
        pass


def _TestResultScope(**kwargs):
    """Build result fixtures from selected members, as a configured model does."""
    scenarios = kwargs.pop("scenarios", None)
    names = ["default"] if scenarios is None else [scenarios] if isinstance(scenarios, str) else scenarios
    if not isinstance(names, (list, tuple)) or not all(isinstance(item, (str, Scenario)) for item in names):
        raise TypeError("_TestResultScope.scenarios should only contain scenario names")
    if not names:
        raise ValueError("_TestResultScope needs at least one scenario")
    name_values = [item.name if isinstance(item, Scenario) else item for item in names]
    if len(set(name_values)) != len(name_values):
        raise ValueError("_TestResultScope.scenarios should not contain duplicate names")
    definitions = kwargs.pop("scenario_definitions", None)
    if definitions is not None and set(name_values) - set(definitions):
        raise ValueError("Missing scenarios")
    definitions = definitions or {}
    declarations = [item if isinstance(item, Scenario) else definitions.get(item, Scenario(name=item)) for item in names]
    cases = kwargs.pop("sensitivity_cases", None)
    cases = [None] if cases is None else cases
    if not cases:
        raise ValueError("_TestResultScope needs at least one sensitivity case")
    members = [scenario._for_case(case, index)
               for index, (case, scenario) in enumerate(
                   (case, scenario) for case in cases for scenario in declarations if scenario.enabled
               )]
    scenario_order = {name: index for index, name in enumerate(name_values)}
    case_order = {"base" if case is None else case.case_id: index for index, case in enumerate(cases)}
    members = sorted(members, key=lambda item: (scenario_order[item.name], case_order[item.sensitivity_case_id]))
    return _Results(expanded_scenarios=members, **kwargs)


class _FakeRun(FileAsset):
    """Small run asset that writes the tables needed by result assets."""

    def __init__(
        self,
        *,
        base_folder: Path,
        name: str,
        plan_steps: pl.DataFrame,
        demand_groups: pl.DataFrame,
        costs: pl.DataFrame,
        iteration_metrics: pl.DataFrame,
        opportunities: pl.DataFrame | None = None,
        reference_plan_steps: FileAsset | None = None,
        transport_zones: FileAsset | None = None,
        surveys: list | None = None,
        iteration_plan_steps: dict[int, pl.DataFrame] | None = None,
        iteration_costs: dict[int, pl.DataFrame] | None = None,
    ) -> None:
        self.frames = {
            "plan_steps": plan_steps,
            "demand_groups": demand_groups,
            "costs": costs,
            "opportunities": opportunities if opportunities is not None else pl.DataFrame(),
            "transitions": pl.DataFrame(),
            "iteration_metrics": iteration_metrics,
        }
        self._reference_plan_steps = reference_plan_steps
        self._iteration_plan_steps = iteration_plan_steps or {1: plan_steps}
        self._iteration_costs = iteration_costs or {}
        self.parameters = SimpleNamespace(
            run=SimpleNamespace(n_steps=max(self._iteration_plan_steps, default=1))
        )
        self.pooled_run_key = 0
        self.population = SimpleNamespace(transport_zones=transport_zones)
        self.surveys = surveys or []
        cache_path = {
            table_name: base_folder / name / f"{table_name}.parquet"
            for table_name in self.frames
        }
        super().__init__({"version": 1, "name": name}, cache_path)

    def get_cached_asset(self):
        """Return lazy parquet readers for the fake run tables."""
        return {
            table_name: pl.scan_parquet(path)
            for table_name, path in self.cache_path.items()
        }

    def _table_asset(self, table_name: str, *, iteration: int | None = None):
        """Return the same transient table interface as a real model run."""
        return _FakeRunTable(self, table_name, iteration)

    def create_and_get_asset(self):
        """Write all fake run tables."""
        for table_name, frame in self.frames.items():
            path = self.cache_path[table_name]
            path.parent.mkdir(parents=True, exist_ok=True)
            frame.write_parquet(path)
        return self.get_cached_asset()

    def _get_expected_diagnostics_inputs(self):
        """Return the fake survey reference asset expected by new diagnostics."""
        return SimpleNamespace(
            population_weighted_plan_steps=self._reference_plan_steps,
            survey_reference_plan_steps=self._reference_plan_steps,
        )

    def iteration_table(self, table_name: str, iteration: int):
        """Return one fake saved iteration table."""
        if table_name == "plan_steps":
            return self._iteration_plan_steps[iteration].lazy()
        if table_name == "costs":
            return self._iteration_costs[iteration].lazy()
        raise ValueError(f"Fake run has no saved iteration table `{table_name}`.")


class _FakeRunTable(InMemoryAsset):
    """Return one in-memory output table for the fake model run."""

    def __init__(
        self,
        run: _FakeRun,
        table_name: str,
        iteration: int | None,
    ) -> None:
        self.run = run
        self.table_name = table_name
        self.iteration = iteration
        super().__init__(
            {
                "run_inputs_hash": run.inputs_hash,
                "table_name": table_name,
                "step": iteration,
            }
        )

    def create_and_get_asset(self):
        """Return the requested fake frame without writing a cache file."""
        if self.iteration is None:
            return self.run.frames[self.table_name]
        if self.table_name == "plan_steps":
            return self.run._iteration_plan_steps[self.iteration]
        if self.table_name == "costs":
            return self.run._iteration_costs[self.iteration]
        if self.table_name == "iteration_metrics":
            return self.run.frames[self.table_name].filter(
                pl.col("step") == self.iteration
            )
        raise ValueError(
            f"Fake run has no iteration table `{self.table_name}`."
        )


class _FakeLazyFrameAsset(FileAsset):
    """Small parquet-backed asset returning one lazy frame."""

    def __init__(self, *, base_folder: Path, name: str, frame: pl.DataFrame) -> None:
        self.frame = frame
        super().__init__({"version": 1, "name": name}, base_folder / f"{name}.parquet")

    def get_cached_asset(self):
        """Return a lazy parquet reader."""
        return pl.scan_parquet(self.cache_path)

    def create_and_get_asset(self):
        """Write the fake frame."""
        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        self.frame.write_parquet(self.cache_path)
        return self.get_cached_asset()


class _FakeTransportZones(FileAsset):
    """Small transport-zone asset with a study-area table."""

    def __init__(self, *, base_folder: Path) -> None:
        self.frame = pd.DataFrame(
            {
                "transport_zone_id": ["z1", "z2"],
                "local_admin_unit_id": ["fr001", "fr001"],
                "is_inner_zone": [True, True],
                "geometry": [None, None],
            }
        )
        self.study_area = SimpleNamespace(
            get=lambda: pd.DataFrame(
                {
                    "local_admin_unit_id": ["fr001"],
                    "country": ["fr"],
                    "geometry": [None],
                }
            )
        , _get=lambda: pd.DataFrame(
                {
                    "local_admin_unit_id": ["fr001"],
                    "country": ["fr"],
                    "geometry": [None],
                }
            ))
        self.study_area._get = self.study_area.get
        super().__init__({"version": 1}, base_folder / "transport_zones.parquet")

    def get_cached_asset(self):
        """Return the transport-zone table."""
        return self.frame

    def create_and_get_asset(self):
        """Write a marker parquet and return the in-memory table."""
        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(self.frame.drop(columns="geometry")).write_parquet(self.cache_path)
        return self.frame


class _FakeSurvey(InMemoryAsset):
    """Small survey asset with the immobility values used by result tests."""

    def __init__(self):
        self.parameters = MobilitySurveyParameters(
            survey_name="test-survey",
            country="fr",
        )
        super().__init__({"parameters": self.parameters})

    def create_and_get_asset(self):
        return {
            "p_immobility": pd.DataFrame(
                {
                    "immobility_weekday": [0.2, 0.1],
                    "immobility_weekend": [0.3, 0.2],
                },
                index=pd.Index(["worker", "retired"], name="csp"),
            )
        }


def _run_factory(base_folder: Path):
    transport_zones = _FakeTransportZones(base_folder=base_folder)
    reference_plan_steps = _FakeLazyFrameAsset(
        base_folder=base_folder,
        name="survey_reference_plan_steps",
        frame=pl.DataFrame(
            {
                "activity_seq_id": [1, 1],
                "home_zone_id": ["z1", "z2"],
                "country": ["fr", "fr"],
                "activity": ["work", "shop"],
                "mode": ["car", "walk"],
                "travel_time": [1.0, 1.0],
                "distance": [8.0, 4.0],
                "duration_per_pers": [8.0, 1.0],
                "departure_time": [8.0, 10.0],
                "arrival_time": [8.5, 10.25],
                "next_departure_time": [17.0, 11.0],
                "n_persons": [2.0, 1.0],
            }
        ),
    )
    survey = _FakeSurvey()

    def run(
        day_type: str,
        *,
        scenario: str | None = None,
        sensitivity_case=None,
        replication: int = 0,
    ):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        sensitivity_case_id = "base" if sensitivity_case is None else sensitivity_case.case_id
        scenario_distance_shift = 3.0 if scenario == "test" else 0.0
        demand_groups = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "n_cars": ["1", "0"],
                "n_persons": [2.0, 1.0],
            }
        )
        plan_steps = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "activity_seq_id": [1, 1],
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "n_cars": ["1", "0"],
                "from": ["z1", "z2"],
                "to": ["z3", "z4"],
                "mode": ["car", "walk"],
                "activity": ["work", "shop"],
                "distance": [
                    10.0 + 10.0 * replication + scenario_distance_shift,
                    5.0 + 2.0 * replication + scenario_distance_shift,
                ],
                "time": [1.0 + replication, 0.5 + 0.2 * replication],
                "cost": [2.0 + 2.0 * replication, 1.0 + 2.0 * replication],
                "ghg_emissions_per_trip": [1.0 + replication, 0.5 + 0.5 * replication],
                "duration_per_pers": [8.5, 0.75],
                "departure_time": [8.0, 10.0],
                "arrival_time": [8.5, 10.25],
                "next_departure_time": [17.0, 11.0],
                "n_persons": [2.0, 1.0],
            }
        )
        iteration_plan_steps = {
            1: plan_steps.with_columns(distance=pl.col("distance") * 0.5).drop(
                ["home_zone_id", "csp", "n_cars"]
            ),
            2: plan_steps.drop(["home_zone_id", "csp", "n_cars"]),
        }
        costs = pl.DataFrame(
            {
                "from": ["z1", "z2"],
                "to": ["z3", "z4"],
                "mode": ["car", "walk"],
                "cost": [2.0 + 2.0 * replication, 1.0 + 2.0 * replication],
                "ghg_emissions_per_trip": [1.0 + replication, 0.5 + 0.5 * replication],
            }
        )
        opportunities = pl.DataFrame(
            {
                "to": ["z3", "z4"],
                "activity": ["work", "shop"],
                "opportunity_capacity": [20.0, 10.0],
            }
        )
        iteration_metrics = pl.DataFrame(
            {
                "step": [1, 2],
                "total_loss": [float(replication), float(replication) + 10.0],
            }
        )
        return _FakeRun(
            base_folder=base_folder,
            name=f"{scenario}-{sensitivity_case_id}-{day_type}-{replication}",
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            costs=costs,
            opportunities=opportunities,
            iteration_metrics=iteration_metrics,
            reference_plan_steps=reference_plan_steps,
            transport_zones=transport_zones,
            surveys=[survey],
            iteration_plan_steps=iteration_plan_steps,
            iteration_costs={1: costs, 2: costs},
        )

    return run


def _results(
    tmp_path: Path,
    *,
    scenarios="default",
    n_replications: int = 2,
    replication=None,
):
    return _TestResultScope(
        run=_run_factory(tmp_path),
        day_type="weekday",
        scenarios=scenarios,
        n_replications=n_replications,
        replication=replication,
    )


def _titled_results(tmp_path: Path):
    return _TestResultScope(
        run=_run_factory(tmp_path),
        day_type="weekday",
        scenarios=["default", "test"],
        n_replications=2,
        scenario_definitions={
            "default": Scenario(name="default", title="Reference"),
            "test": Scenario(name="test", title="Project test"),
        },
    )


def test_scenario_gap_uses_the_selected_modes(tmp_path):
    """The displayed car distance and its paired gap use the same trips."""
    results = _results(tmp_path, scenarios=["default", "test"])
    values = resolve_for_test(results.metrics.travel_distance(
        modes=["car"], reference=("scenario", "default"),
    ))
    assert values.height == 1
    row = values.row(0, named=True)
    assert row["gap"] == pytest.approx(6.0)
    assert row["travel_distance"] - row["travel_distance_reference"] == pytest.approx(6.0)


@pytest.mark.parametrize("grouped", [False, True])
def test_metric_counts_replication_with_no_matching_trips(tmp_path, grouped):
    results = _results(tmp_path)
    for context in results.run_contexts:
        if context.replication == 1:
            context.run.frames["plan_steps"] = context.run.frames["plan_steps"].filter(
                pl.col("mode") != "car"
            )
            context.run._iteration_plan_steps[2] = context.run._iteration_plan_steps[2].filter(
                pl.col("mode") != "car"
            )
    metric = resolve_for_test(results.metrics.trip_count(modes=["car"], by_variable="mode" if grouped else None))
    assert metric["trip_count"].to_list() == [1.0]
    assert metric["n_replications"].to_list() == [2]


def test_metric_total_share_is_undefined_for_zero_replication():
    values = pl.DataFrame({
        "scenario": ["default", "default", "default", "default"],
        "sensitivity_case": ["base"] * 4,
        "day_type": ["weekday"] * 4,
        "step": [1] * 4,
        "replication": [0, 0, 1, 1],
        "mode": ["car", "walk", "car", "walk"],
        "trip_count": [0.0, 0.0, 0.0, 2.0],
    })
    shares = GroupDayTripsResultMetrics._with_metric_total_share_by_replication(
        values, denominator_columns=[], group_columns=["mode"],
        value_column="trip_count", output_column="share",
    ).sort(["replication", "mode"])
    assert shares["share"].to_list() == [None, None, 0.0, 1.0]


def test_zero_trip_run_keeps_counts_and_immobility(tmp_path, caplog):
    results = _results(tmp_path, replication=0)
    run = results.first_run
    run.frames["plan_steps"] = run.frames["plan_steps"].with_columns(pl.lit(0).alias("activity_seq_id"))
    for step, frame in run._iteration_plan_steps.items():
        run._iteration_plan_steps[step] = frame.with_columns(pl.lit(0).alias("activity_seq_id"))
    count = resolve_for_test(results.metrics.trip_count())
    immobility = resolve_for_test(results.metrics.immobility())
    assert count["trip_count"].to_list() == [0.0]
    assert immobility["p_immobility"].to_list() == [1.0, 1.0]
    assert "No trips were represented" in caplog.text


def test_incomplete_stay_home_rows_do_not_trigger_zero_trip_warning(tmp_path, caplog):
    results = _results(tmp_path, replication=0)
    run = results.first_run
    run._iteration_plan_steps[2] = run._iteration_plan_steps[2].head(1).with_columns(
        pl.lit(0).alias("activity_seq_id")
    )
    with pytest.raises(ValueError, match="do not account for the represented population"):
        resolve_for_test(results.metrics.trip_count(steps=2))
    assert "No trips were represented" not in caplog.text


def test_modal_share_evolution_keeps_zero_trip_shares_undefined(tmp_path):
    results = _results(tmp_path, replication=0)
    run = results.first_run
    run._iteration_plan_steps[1] = run._iteration_plan_steps[1].with_columns(
        pl.lit(0).alias("activity_seq_id")
    )
    shares = resolve_for_test(results.metrics.modal_share_evolution(steps=1, modes=["car"]))
    assert shares["n_trips"].to_list() == [0.0]
    assert shares["modal_share"].to_list() == [None]


def test_zero_trip_warning_is_once_per_scope_in_batch(tmp_path, caplog):
    results = _results(tmp_path, replication=0)
    run = results.first_run
    run._iteration_plan_steps[1] = run._iteration_plan_steps[1].with_columns(
        pl.lit(0).alias("activity_seq_id")
    )
    results.get_all(
        count=results.metrics.trip_count(steps=1),
        immobility=results.metrics.immobility(steps=1),
    )
    warnings = [record for record in caplog.records if "No trips were represented" in record.message]
    assert len(warnings) == 1
    assert "weekday" in warnings[0].message and "replication 0" in warnings[0].message


def test_zero_trip_coverage_allows_rounding_for_large_weights(tmp_path, caplog):
    results = _results(tmp_path, replication=0)
    run = results.first_run
    run.frames["demand_groups"] = run.frames["demand_groups"].with_columns(
        (pl.col("n_persons") * 1e9).alias("n_persons")
    )
    run._iteration_plan_steps[1] = run._iteration_plan_steps[1].with_columns(
        pl.lit(0).alias("activity_seq_id"),
        (pl.col("n_persons") * 1e9 + 0.1).alias("n_persons"),
    )
    resolve_for_test(results.metrics.trip_count(steps=1))
    assert "No trips were represented" in caplog.text


def test_final_trip_counts_use_allocation_without_final_costs(tmp_path, monkeypatch):
    results = _results(tmp_path, replication=0)
    run = results.first_run
    requirements_seen = []
    original = _FakeRunTable.create_and_get_asset

    def forbid_final_plan(table):
        if table.table_name == "costs" or (table.table_name == "plan_steps" and table.iteration is None):
            pytest.fail("A final trip count should not build enriched trips or final costs")
        return original(table)

    class Coordinator(InMemoryAsset):
        def __init__(self):
            super().__init__({"test": "final-allocation"})
            self.parameters = SimpleNamespace(run=SimpleNamespace(n_steps=2),
                                              outputs=SimpleNamespace(checkpoint_each_step=False))
        def _advance_pooled_run_step(self):
            pass
        def get(self, *, step_consumer=None, requirements=None):
            requirements_seen.append(requirements)
            for step in (1, 2):
                step_consumer(step, None)
        _get = get

    run.pooled_run = Coordinator()
    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", forbid_final_plan)
    requests = {"total": results.metrics.trip_count(), "by_mode": results.metrics.trip_count(by_variable="mode"),
                "earlier": results.metrics.trip_count(steps=1)}
    plan = results.explain(**requests)
    assert plan["lanes"][0]["final_costs"] == "not needed"
    values = results.get_all(**requests)
    assert values["total"]["trip_count"].to_list() == [3.0]
    assert values["by_mode"]["trip_count"].sum() == 3.0
    assert len(requirements_seen) == 1 and not requirements_seen[0].final_outputs


def test_step_history_requests_enable_recording_without_changing_the_default(tmp_path):
    results = _results(tmp_path, replication=0)
    coordinator = SimpleNamespace(parameters=SimpleNamespace(
        run=SimpleNamespace(n_steps=2), outputs=SimpleNamespace(checkpoint_each_step=False),
    ))
    runner = SimulationRunner(requests=[], resolver=None)
    counts = results.metrics.trip_count(steps=1)
    history = results.tables.step_metrics(steps=1)
    assert not runner._simulation_requirements(coordinator, requests=[counts]).record_diagnostics
    assert runner._simulation_requirements(coordinator, requests=[history]).record_diagnostics


def test_activity_bins_include_missing_replications():
    scope = {"scenario": ["default"] * 3, "sensitivity_case": ["base"] * 3,
             "day_type": ["weekday"] * 3, "step": [1] * 3,
             "source": ["model"] * 3, "replication": [0, 0, 1]}
    series = pl.DataFrame({**scope, "time_bin_start": [8.0] * 3, "time_label": ["8"] * 3,
                           "label": ["work", "home", "home"], "n_persons": [10.0, 90.0, 100.0]})
    result = ActivityTimeSeries.combine_replications(series)
    assert result.filter(pl.col("label") == "work")["n_persons"].item() == 5.0
    assert result["n_persons"].sum() == 100.0
    durations = pl.DataFrame({**scope, "activity": ["work"] * 3,
        "duration_bin_start": [1.0, 2.0, 2.0], "duration_bin_end": [2.0, 3.0, 3.0],
        "duration_bin_mid": [1.5, 2.5, 2.5], "duration_label": ["1-2", "2-3", "2-3"],
        "weighted_visits": [1.0, 1.0, 2.0], "person_hours": [1.0, 2.0, 4.0],
        "probability": [0.5, 0.5, 1.0]})
    result = ActivityDurationDistribution.combine_replications(durations)
    assert result["probability"].sum() == pytest.approx(1.0)
    assert result.filter(pl.col("duration_label") == "1-2")["probability"].item() == 0.25


def test_metric_shares_are_averaged_after_normalizing_each_seed(tmp_path):
    results = _results(tmp_path)
    table = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode", normalize_by="metric_total", normalize_scope="study_area"
    ))
    car = table.filter(pl.col("mode") == "car").row(0, named=True)
    assert car["travel_distance_share"] == pytest.approx((20 / 25 + 40 / 47) / 2)
    assert car["travel_distance_share_std"] == pytest.approx(abs(20 / 25 - 40 / 47) / 2**0.5)


def test_metric_can_return_each_replication_for_paired_comparisons(tmp_path):
    results = _results(tmp_path)
    values = results.get_all(
        individual=results.metrics.travel_distance(by_variable="mode", per_replication=True),
        average=results.metrics.travel_distance(by_variable="mode"),
    )
    car = values["individual"].filter(pl.col("mode") == "car").sort("replication")
    assert car["replication"].to_list() == [0, 1]
    assert car["travel_distance"].to_list() == pytest.approx([20.0, 40.0])
    assert values["average"].filter(pl.col("mode") == "car")["travel_distance"].item() == pytest.approx(30.0)


def test_per_replication_metric_rejects_reference_and_plot(tmp_path):
    results = _results(tmp_path)
    with pytest.raises(ValueError, match="Per-replication"):
        results.metrics.trip_count(by_variable="mode", per_replication=True, reference="external")
    with pytest.raises(ValueError, match="Per-replication"):
        results.metrics.trip_count(by_variable="mode", per_replication=True, output="plot")


@pytest.fixture(autouse=True)
def _project_data_folder(tmp_path, monkeypatch):
    """Point result assets at each test's temporary folder."""
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))


def _record_metric_plot(monkeypatch, name: str) -> list[dict]:
    """Patch one metric plot helper and record all calls."""
    calls = []

    def fake_plot(*args, **kwargs):
        calls.append({"args": args, "kwargs": kwargs})
        return go.Figure()

    monkeypatch.setattr(f"mobility.trips.group_day_trips.results.metrics.{name}", fake_plot)
    return calls


def test_results_scope_selects_all_replications(tmp_path):
    """The result scope includes every configured seed."""
    results = _TestResultScope(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default"], n_replications=2,
    )
    assert results.scenarios == ["default"]
    assert results.day_type == "weekday"
    assert results.replications == [0, 1]


def test_results_rejects_empty_and_duplicate_scenarios(tmp_path, monkeypatch):
    """Check that scenario selection fails before any run is built."""

    with pytest.raises(ValueError, match="at least one scenario"):
        _TestResultScope(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios=[],
            n_replications=2,
        )

    with pytest.raises(ValueError, match="duplicate"):
        _TestResultScope(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios=["default", "default"],
            n_replications=2,
        )


def test_results_rejects_scenarios_missing_from_manifest(tmp_path, monkeypatch):
    """Check that scenario selection uses the configured scenario manifest."""

    with pytest.raises(ValueError, match="Missing scenarios"):
        _TestResultScope(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios=["unknown"],
            n_replications=2,
            scenario_definitions={"default": Scenario(name="default")},
        )


def test_results_object_no_longer_accepts_iterations(tmp_path, monkeypatch):
    """Check iteration selection belongs to tables and metrics."""

    with pytest.raises(TypeError, match="unexpected keyword"):
        _TestResultScope(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios="default",
            iterations=[1, 2],
            n_replications=2,
    )


def test_sensitivity_metric_compares_cases_to_base(tmp_path, monkeypatch):
    """Check sensitivity metrics keep scenario and compare each case to base."""
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    base_factory = _run_factory(tmp_path)

    def run(day_type: str, *, scenario: str | None = None, sensitivity_case=None, replication: int = 0):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        fake_scenario = scenario
        if sensitivity_case is not None:
            fake_scenario = f"{scenario}-{sensitivity_case.case_id}"
        run_asset = base_factory(day_type, scenario=fake_scenario, replication=replication)
        if sensitivity_case is not None:
            run_asset.frames["plan_steps"] = run_asset.frames["plan_steps"].with_columns(
                pl.when(pl.col("mode") == "car")
                .then(pl.col("distance") + 2.0)
                .otherwise(pl.col("distance"))
                .alias("distance")
            )
        return run_asset

    setup = SimpleNamespace(
        modes=[],
        activities=[],
        parameters={
            "car_cost": SensitivityValue.relative(
                1.0,
                changes=[0.2],
                name="car_cost",
                label="Car cost",
                labels=["+20%"],
            )
        },
        results=lambda day_type, scenarios, sensitivity_cases: _TestResultScope(
            run=run,
            day_type=day_type,
            scenarios=scenarios,
            n_replications=1,
            sensitivity_cases=sensitivity_cases,
        ),
    )
    setup.sensitivity_cases = [
        None,
        SensitivityCase(
            case_id="car_cost_1",
            parameter_name="car_cost",
            parameter_label="Car cost",
            variation_type="relative",
            variation_value=0.2,
            variation_label="+20%",
        ),
    ]

    analysis = GroupDayTripsSensitivityAnalysis(setup=setup, scenarios=["default"])

    scope = setup.results("weekday", ["default"], analysis.cases)
    setup.day_type = scope.day_type
    setup.scenarios = scope.scenarios
    setup.sensitivity_cases = scope.sensitivity_cases
    setup._metric_builder = scope._metric_builder
    result = analysis.travel_distance(by_variable="mode")
    car_result = result.filter(pl.col("mode") == "car").table

    assert car_result["scenario"].to_list() == ["default"]
    assert car_result["step"].to_list() == [2]
    assert car_result["parameter"].to_list() == ["Car cost"]
    assert car_result["variation"].to_list() == ["+20%"]
    assert car_result["gap"].to_list() == [4.0]
    assert car_result["travel_distance_std"].to_list() == [None]
    walk_result = analysis.travel_distance(by_variable="mode", modes=["walk"]).table
    assert walk_result["mode"].to_list() == ["walk"]


def test_result_tables_add_scope_columns(tmp_path, monkeypatch):
    """Check that raw tables keep run identity columns after concatenation."""
    results = _results(tmp_path)

    outputs = results.get_all(
        plan_steps=results.tables.plan_steps(),
        iteration_metrics=results.diagnostics.step_metrics(),
    )
    plan_steps = outputs["plan_steps"].sort("replication").collect()
    iteration_metrics = outputs["iteration_metrics"].sort("replication").collect()

    assert plan_steps["scenario"].to_list() == ["default", "default", "default", "default"]
    assert plan_steps["day_type"].to_list() == ["weekday", "weekday", "weekday", "weekday"]
    assert plan_steps["step"].to_list() == [2, 2, 2, 2]
    assert plan_steps["replication"].to_list() == [0, 0, 1, 1]
    assert iteration_metrics["step"].to_list() == [2, 2]

    selected = resolve_for_test(results.tables.plan_steps(columns=["step", "mode"])).collect()
    assert selected.columns == ["step", "mode"]
    assert iteration_metrics["total_loss"].to_list() == [10.0, 11.0]


def test_get_all_shares_run_outputs_between_metrics_and_tables(tmp_path, monkeypatch):
    """Check a mixed result batch builds each run output only once."""
    plan_step_builds = []
    create_and_get_asset = _FakeRunTable.create_and_get_asset

    def record_plan_step_build(table_asset):
        if table_asset.table_name == "plan_steps":
            plan_step_builds.append((table_asset.run.name, table_asset.iteration))
        return create_and_get_asset(table_asset)

    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", record_plan_step_build)
    results = _results(tmp_path, replication=0)
    trip_count = results.metrics.trip_count(by_variable="mode")
    plan_steps = results.tables.plan_steps()

    assert plan_step_builds == []

    outputs = results.get_all(trip_count=trip_count, plan_steps=plan_steps)

    assert outputs["trip_count"].height == 2
    assert outputs["plan_steps"].collect().height == 2
    assert set(plan_step_builds) == {("default-base-weekday-0", None), ("default-base-weekday-0", 2)}
    assert len(plan_step_builds) == 2


def test_configured_outputs_run_as_one_joint_batch(tmp_path, monkeypatch):
    """The configured model plans a metric, raw table and plot together."""
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    lane_calls = []
    factory = _run_factory(tmp_path)
    plan_builds = []
    original_table_build = _FakeRunTable.create_and_get_asset

    def record_table_build(table):
        if table.table_name == "plan_steps":
            plan_builds.append((table.run.inputs["name"], table.iteration))
        return original_table_build(table)

    def build_lane(setup, parameters, day_type, scenarios, replication):
        lane_calls.append([(scenario.name, scenario.sensitivity_case_id) for scenario in scenarios])
        runs = {
            scenario.scenario_id: factory(
                day_type.value, scenario=scenario.name, sensitivity_case=scenario.sensitivity_case, replication=replication,
            )
            for scenario in scenarios
        }
        return SimpleNamespace(runs=runs)

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", record_table_build)
    monkeypatch.setattr(
        _FakeRun, "parameters_dataframe",
        lambda self, recursive=True: pd.DataFrame({"parameter": ["test"], "value": [1]}),
        raising=False,
    )
    parameters = GroupDayTripsParameters()
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=parameters,
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {
            "counts": day_trip_outputs.trip_count(by_variable="mode"),
            "self": day_trip_outputs.trip_count(by_variable="mode"),
            "steps": day_trip_outputs.plan_steps(),
            "plot": day_trip_outputs.trip_count(by_variable="mode", output="plot"),
            "parameters": day_trip_outputs.parameters(),
        })
    assert not hasattr(model, "get_all")
    assert not hasattr(model, "metrics")
    assert not hasattr(model, "tables")
    plan = model_batch.explain()
    assert plan["outputs"]["plot"]["type"] == "plot"
    assert "self" in plan["outputs"]
    assert plan["run_count"] == 2
    assert lane_calls == [[("default", "base"), ("test", "base")]]
    model.modes.append(InMemoryAsset({"name": "changed"}))
    with pytest.raises(ValueError, match="simulation scope has changed"):
        model_batch.compute()
    model.modes.pop()
    values = model_batch.compute()
    assert set(values["counts"]["scenario"]) == {"default", "test"}
    assert_frame_equal(values["self"], values["counts"])
    assert values["steps"].collect().height == 4
    assert len(values["plot"].data) == 2
    assert set(values["parameters"]["scenario"]) == {"default", "test"}
    assert len(lane_calls) == 1
    assert set(plan_builds) == {(f"{name}-base-weekday-0", step)
                                for name in ("default", "test") for step in (None, 2)}
    assert len(plan_builds) == 4
    values["steps"].close()
    assert model.parameters is parameters
    parameters.run.n_steps += 1
    with pytest.raises(ValueError, match="simulation scope has changed"):
        model_batch.explain()


def test_configured_outputs_detect_unnamed_sensitivity_in_joint_cohort(tmp_path, monkeypatch):
    from mobility.transport.modes.core.transport_mode import TransportMode
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    cost = PathGeneralizedCost(
        InMemoryAsset({}), GeneralizedCostParameters(
            cost_constant=SensitivityValue.relative(3.0, [-0.2, 0.2]),
        ), "car",
    )
    mode = TransportMode(name="car", travel_costs=cost.inputs["travel_costs"],
                         generalized_cost=cost, ghg_intensity=0.0)
    factory = _run_factory(tmp_path)
    lane_calls = []

    def build_lane(setup, parameters, day_type, scenarios, replication):
        lane_calls.append([(scenario.name, scenario.sensitivity_case_id) for scenario in scenarios])
        return SimpleNamespace(runs={
            scenario.scenario_id: factory(
                day_type.value, scenario=scenario.name, sensitivity_case=scenario.sensitivity_case, replication=replication,
            )
            for scenario in scenarios
        })

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    model = PopulationGroupDayTrips(
        population=object(), modes=[mode], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"trips": day_trip_outputs.trip_count(by_variable="mode")})
    plan = model_batch.explain()
    assert plan["run_count"] == 6
    assert plan["sensitivity_cases"][1]["label"] == "Car · cost constant"
    values = model_batch.compute()["trips"]
    assert lane_calls == [[
        (name, case)
        for case in ["base", "car.generalized_cost.cost_constant_1", "car.generalized_cost.cost_constant_2"]
        for name in ["default", "test"]
    ]]
    assert values.select("scenario", "sensitivity_case").unique().height == 6


def test_plot_requests_share_metric_work_and_do_not_run_when_declared(tmp_path, monkeypatch):
    """Tables and differently styled plots share one planned metric."""
    calls = []
    execute = SimulationRunner.execute

    def record_execute(runner):
        calls.append(len(runner.requests))
        return execute(runner)

    monkeypatch.setattr(SimulationRunner, "execute", record_execute)
    results = _results(tmp_path, replication=0)
    table = results.metrics.trip_count(by_variable="mode")
    plot = results.metrics.trip_count(by_variable="mode", output="plot", width=500)
    wide_plot = results.metrics.trip_count(by_variable="mode", output="plot", width=800)
    raw = results.tables.plan_steps()
    description = results.explain(table=table, plot=plot, raw=raw)
    assert calls == []
    assert description["outputs"]["plot"]["type"] == "plot"
    assert description["outputs"]["plot"]["shared_with"] == ["table"]

    outputs = results.get_all(table=table, plot=plot, wide_plot=wide_plot, raw=raw)
    assert calls == [2]
    assert outputs["table"].height == 2
    assert outputs["plot"].layout.width == 500
    assert outputs["wide_plot"].layout.width == 800
    assert outputs["raw"].collect().height == 2
    outputs["raw"].close()


def test_plot_renderer_failure_closes_batch_tables(tmp_path, monkeypatch):
    """A failed plot must not leave the batch's temporary tables open."""
    results = _results(tmp_path, replication=0)
    plot = results.metrics.trip_count(by_variable="mode", output="plot")
    closed = []
    close = ResultTable.close

    def record_close(table):
        closed.append(table)
        close(table)

    def fail_render(values):
        raise ValueError("plot failed")

    monkeypatch.setattr(ResultTable, "close", record_close)
    plot.render = fail_render
    with pytest.raises(ValueError, match="plot failed"):
        results.get_all(raw=results.tables.plan_steps(), plot=plot)
    assert closed and closed[0]._storage._closed


def test_plot_request_rejects_another_results_scope(tmp_path):
    results = _results(tmp_path, replication=0)
    other = _results(tmp_path, replication=0)
    plot = other.metrics.trip_count(by_variable="mode", output="plot")
    with pytest.raises(ValueError, match="different configured model"):
        results.get_all(plot=plot)


def test_get_all_preserves_the_callers_resolver_values(tmp_path):
    results = _results(tmp_path, replication=0)
    marker = InMemoryAsset({"name": "caller-value"})
    with asset_resolution_context() as resolver:
        value = resolver.get_in_memory_asset(marker, object)
        table = results.get_all(steps=results.tables.plan_steps())["steps"]
        assert resolver.in_memory_values[asset_graph_key(marker)] is value
        assert table.collect().height == 2
        table.close()


def test_mnl_flow_diagnostic_is_a_separate_final_table(tmp_path):
    results = _results(tmp_path, replication=0)
    flows = pl.DataFrame({"from": [1], "to": [2], "mode": ["car"], "n_persons": [25.]})
    for context in results.run_contexts:
        context.run.frames["mnl_od_mode_flows"] = flows
    request = results.tables.mnl_od_mode_flows()
    assert request.uses_last_iteration
    actual = results.get_all(mnl=request)["mnl"].collect()
    assert actual["n_persons"].to_list() == [25.]


def test_detailed_costs_are_transient_tables(tmp_path):
    results = _results(tmp_path, replication=0)
    request = results.tables.costs(steps=1, columns=["step", "mode", "cost"])
    table = resolve_for_test(request)
    assert table.collect().columns == ["step", "mode", "cost"]
    assert not list((tmp_path / "group_day_trips" / "metrics").glob("*travel_costs*"))
    table.close()


def test_result_tables_can_include_multiple_scenarios(tmp_path, monkeypatch):
    """Check that one result set can concatenate several scenarios."""
    results = _results(tmp_path, scenarios=["default", "test"])

    plan_steps = resolve_for_test(results.tables.plan_steps()).collect()

    assert results.scenarios == ["default", "test"]
    assert plan_steps["scenario"].sort().to_list() == [
        "default",
        "default",
        "default",
        "default",
        "test",
        "test",
        "test",
        "test",
    ]


def test_result_tables_can_select_saved_iterations(tmp_path, monkeypatch):
    """Check that raw plan steps can be read from saved iteration artifacts."""
    results = _results(tmp_path, replication=0)

    plan_steps = (
        resolve_for_test(results.tables.plan_steps(steps=[1, 2])
        )
        .sort(["step", "mode"])
        .collect()
    )

    assert plan_steps["step"].to_list() == [1, 1, 2, 2]
    assert plan_steps["distance"].to_list() == pytest.approx([5.0, 2.5, 10.0, 5.0])


def test_raw_tables_stream_one_replication_lane_at_a_time(tmp_path, monkeypatch):
    """Reduce mixed requests one seed at a time, including paired gaps."""
    results = _results(tmp_path, scenarios=["default", "test"])
    events = []
    # One seed has no walking trips; its missing group must count as zero.
    for context in results.run_contexts:
        if context.replication == 0:
            for step, frame in context.run._iteration_plan_steps.items():
                context.run._iteration_plan_steps[step] = frame.filter(pl.col("mode") != "walk")
        else:
            context.run.frames["demand_groups"] = context.run.frames["demand_groups"].with_columns(
                n_persons=pl.col("n_persons") * 2
            )
    requests = {
        "table": results.tables.plan_steps(steps="all"),
        "costs": results.tables.costs(steps="all", columns=["replication", "step", "mode", "cost"]),
        "final_costs": results.tables.costs(columns=["replication", "step", "mode", "cost"]),
        "trips": results.metrics.trip_count(by_variable="mode", steps="all"),
        "distance": results.metrics.travel_distance(by_variable="mode", steps="all"),
        "cost": results.metrics.cost(by_variable="mode", steps="all"),
        "emissions": results.metrics.ghg_emissions(by_variable="mode", steps="all"),
        "gap": results.metrics.trip_count(
            by_variable="mode", steps="all", reference=("scenario", "default")
        ),
        "filtered": results.metrics.trip_count(by_variable="mode", steps="all", modes=["car"]),
        "filtered_gap": results.metrics.trip_count(
            by_variable="mode", steps="all", modes=["car"], reference=("scenario", "default"),
        ),
        "filtered_share_gap": results.metrics.travel_distance(
            by_variable="mode", steps="all", modes=["car"], normalize_by="metric_total",
            normalize_scope="study_area", reference=("scenario", "default"),
        ),
        "filtered_person_gap": results.metrics.trip_count(
            by_variable="mode", steps="all", modes=["car"], normalize_by="person_count",
            normalize_scope="study_area", reference=("scenario", "default"),
        ),
        "shares": results.metrics.trip_count(
            by_variable="mode", steps="all", normalize_by="metric_total", normalize_scope="study_area"
        ),
        "share_gap": results.metrics.travel_distance(
            by_variable="mode", steps="all", normalize_by="metric_total", normalize_scope="study_area",
            reference=("scenario", "default"),
        ),
        "per_person": results.metrics.trip_count(
            by_variable="mode", steps="all", normalize_by="person_count", normalize_scope="study_area",
        ),
        "person_gap": results.metrics.travel_distance(
            by_zone="home_zone", steps="all", normalize_by="person_count", normalize_scope="zone",
            reference=("scenario", "default"),
        ),
        "demand_groups": results.metrics.trip_count_by_demand_group(steps="all"),
        "inner_demand_groups": results.metrics.trip_count_by_demand_group(steps="all", inner_zone_residents_only=True),
        "immobility": results.metrics.immobility(steps="all"),
        "survey_immobility": results.metrics.immobility(reference="external"),
        "survey_immobility_history": results.metrics.immobility(reference="external", steps="all"),
        "durations": results.metrics.activity_duration_distribution(steps="all"),
        "survey_durations": results.metrics.activity_duration_distribution(reference="external"),
        "activity_time": results.metrics.activity_time_series(steps="all", interval_minutes=60),
        "survey_activity_time": results.metrics.activity_time_series(reference="external", interval_minutes=60),
        "inner_durations": results.metrics.activity_duration_distribution(
            steps="all", reference="external", inner_zone_residents_only=True),
        "inner_activity_time": results.metrics.activity_time_series(
            steps="all", reference="external", inner_zone_residents_only=True, interval_minutes=60),
        "occupation": results.metrics.opportunity_occupation(
            steps="all", inner_zone_residents_only=False,
        ),
        "occupation_inner": results.metrics.opportunity_occupation(
            steps="all", inner_zone_residents_only=True,
        ),
        "external": results.metrics.trip_count(by_variable="mode", reference="external"),
        "external_history": results.metrics.trip_count(by_variable="mode", reference="external", steps="all"),
        "external_first": results.metrics.trip_count(by_variable="mode", reference="external", steps=1),
        "external_history_share": results.metrics.travel_distance(
            by_variable="mode", reference="external", steps="all", normalize_by="metric_total",
            normalize_scope="study_area",
        ),
        "external_values": results.metrics.trip_count(
            by_variable="mode", normalize_by="person_count", normalize_scope="study_area",
            reference="external", reference_view="values",
        ),
    }
    with asset_resolution_context():
        expected = {
            name: (pl.concat([request.compute_iteration(step) for step in request.selected_iterations])
                   if request.compute_iteration is not None else request.compute())
            for name, request in requests.items() if name not in {"table", "costs", "final_costs"}
        }
        expected_costs = pl.concat([
            requests["costs"].compute_iteration(step).collect() for step in (1, 2)
        ])
        expected_final_costs = requests["final_costs"].compute_iteration(2).collect()

    class FakeCoordinator(InMemoryAsset):
        def __init__(self, replication):
            super().__init__({"replication": replication})
            self.replication = replication
            self.parameters = SimpleNamespace(run=SimpleNamespace(n_steps=2),
                                              outputs=SimpleNamespace(checkpoint_each_step=False))
            self._cached_result = None
            self.current_step = 0

        def _advance_pooled_run_step(self):
            pass

        def create_and_get_asset(self):
            raise AssertionError("The test coordinator must use its live callback.")

        def get(self, *, step_consumer=None, requirements=None):
            if step_consumer is None:
                return SimpleNamespace(current_iteration=self.current_step)
            for step in range(1, self.parameters.run.n_steps + 1):
                self.current_step = step
                events.append((self.replication, step))
                step_consumer(step, None)
            return SimpleNamespace(current_iteration=self.current_step)
        _get = get

    coordinators = {replication: FakeCoordinator(replication) for replication in (0, 1)}
    for context in results.run_contexts:
        context.run.pooled_run = coordinators[context.replication]
    table_builds = []
    original_table_build = _FakeRunTable.create_and_get_asset

    def record_table_build(table):
        table_builds.append((table.run.inputs["name"], table.table_name, table.iteration))
        return original_table_build(table)

    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", record_table_build)
    outputs = results.get_all(**requests)
    table = outputs["table"]
    rows = table.collect()
    assert events == [(0, 1), (0, 2), (1, 1), (1, 2)]
    plan_builds = [entry for entry in table_builds if entry[1] == "plan_steps"]
    assert len(plan_builds) == len(set(plan_builds))
    assert {(context.run.inputs["name"], "plan_steps", step)
            for context in results.run_contexts for step in (1, 2)} <= set(plan_builds)
    assert rows.group_by(["replication", "scenario", "step"]).len().height == 8
    for name, expected_table in (("costs", expected_costs), ("final_costs", expected_final_costs)):
        actual_table = outputs[name].collect()
        assert_frame_equal(actual_table.sort(actual_table.columns), expected_table.sort(expected_table.columns))
        outputs[name].close()
    for name, expected_value in expected.items():
        actual = outputs[name]
        assert_frame_equal(actual.sort(actual.columns), expected_value.sort(expected_value.columns),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    first = outputs["external_history"].filter(pl.col("step") == 1)
    assert_frame_equal(first.sort(first.columns), outputs["external_first"].sort(first.columns))
    assert first["trip_count_reference"].null_count() == 0
    table.close()

    # A cached derived metric must not rerun its cached input. A raw table
    # requested alongside it still advances each replication just once.
    events.clear()
    derived = Metric(
        name="cached_derived_trips", results=results, dependencies=[requests["trips"]],
        planned_outputs=requests["trips"].planned_outputs, query={},
        compute=lambda: resolve_for_test(requests["trips"]).with_columns(plus_one=pl.col("trip_count") + 1),
    )
    derived.cache_path = tmp_path / "cached-derived.parquet"
    derived.hash_path = tmp_path / "cached-derived.inputs-hash"
    expected_derived = resolve_for_test(derived)
    assert events == []
    cached = results.get_all(derived=derived)["derived"]
    assert_frame_equal(cached, expected_derived)
    assert events == []
    mixed_cached = results.get_all(derived=derived, table=results.tables.plan_steps(steps="all"))
    assert_frame_equal(mixed_cached["derived"], expected_derived)
    assert events == [(0, 1), (0, 2), (1, 1), (1, 2)]
    mixed_cached["table"].close()

    # A custom metric can declare scoped tables and use them after both lanes,
    # without causing another execution or keeping the complete tables in RAM.
    events.clear()
    selected_columns = ["scenario", "replication", "step"]
    dependency = results.tables.plan_steps(steps="all", columns=selected_columns)
    reference = _FakeLazyFrameAsset(
        base_folder=tmp_path, name="custom-reference", frame=pl.DataFrame({"factor": [2]}),
    )
    custom = Metric(
        name="custom_step_rows", results=results, dependencies=[dependency, reference],
        planned_outputs=dependency.planned_outputs, query={},
        compute=lambda: resolve_for_test(dependency).group_by(["replication", "scenario", "step"]).len()
        .join(resolve_for_test(reference), how="cross"),
    )
    custom.cache_path = tmp_path / "custom-step-rows.parquet"
    custom.hash_path = tmp_path / "custom-step-rows.inputs-hash"
    append = ResultTable._append
    written = []

    def count_append(result, value):
        written.append(Path(result._directory.name))
        append(result, value)

    monkeypatch.setattr(ResultTable, "_append", count_append)
    mixed = results.get_all(
        table=results.tables.plan_steps(steps="all", columns=selected_columns), custom=custom,
    )
    monkeypatch.setattr(ResultTable, "_append", append)
    expected_rows = (mixed["table"].collect().group_by(["replication", "scenario", "step"]).len()
                     .with_columns(factor=pl.lit(2, dtype=pl.Int64)))
    assert_frame_equal(mixed["custom"].sort(expected_rows.columns), expected_rows.sort(expected_rows.columns))
    assert events == [(0, 1), (0, 2), (1, 1), (1, 2)]
    assert len(written) == 4 and len(set(written)) == 1
    mixed["table"].close()

    # A metric failure must also remove its captured dependency fragments.
    directories = []
    append = ResultTable._append

    def record_append(result, value):
        directories.append(Path(result._directory.name))
        append(result, value)

    def fail_metric():
        raise RuntimeError("custom metric failed")

    failed = Metric(
        name="failed_custom", results=results, dependencies=[dependency],
        planned_outputs=dependency.planned_outputs, query={}, compute=fail_metric,
    )
    monkeypatch.setattr(ResultTable, "_append", record_append)
    with pytest.raises(RuntimeError, match="custom metric failed"):
        results.get_all(custom=failed)
    assert directories and all(not directory.exists() for directory in directories)
    monkeypatch.setattr(ResultTable, "_append", append)

    # Failure and cancellation in a later lane must remove earlier fragments.
    append = ResultTable._append
    for error in (RuntimeError("result write failed"), KeyboardInterrupt()):
        directories = []

        def fail_later_append(result, value):
            directories.append(Path(result._directory.name))
            if len(directories) == 3:
                raise error
            append(result, value)

        monkeypatch.setattr(ResultTable, "_append", fail_later_append)
        with asset_resolution_context() as resolver:
            with pytest.raises(type(error)):
                results.get_all(table=results.tables.plan_steps(steps="all"))
            assert getattr(resolver, "result_coordinator", None) is None
        assert directories and all(not directory.exists() for directory in directories)

    # A later step with a missing requested column must also clean up the
    # fragments that were successfully written for the earlier step.
    directories = []
    monkeypatch.setattr(ResultTable, "_append", record_append)
    results.run_contexts[0].run._iteration_plan_steps[2] = (
        results.run_contexts[0].run._iteration_plan_steps[2].drop("mode")
    )
    with pytest.raises(ValueError, match="mode"):
        results.get_all(table=results.tables.plan_steps(steps="all", columns=["scenario", "mode"]))
    assert directories and all(not directory.exists() for directory in directories)


def test_custom_metric_with_non_file_dependency_stays_conservative(tmp_path):
    results = _results(tmp_path, replication=0)
    table = results.tables.plan_steps(steps="all")
    reference = _FakeLazyFrameAsset(
        base_folder=tmp_path, name="derived-reference", frame=pl.DataFrame({"factor": [2]}),
    )
    reference.inputs["source"] = InMemoryAsset({"name": "unknown source"})
    custom = Metric(
        name="custom_derived", results=results, dependencies=[table, reference], query={},
        compute=lambda: pl.DataFrame(),
    )
    assert SimulationRunner._capturable_tables(custom) is None
    assert SimulationRunner._final_requirements([custom], 2) == (True, True)
    inconsistent = Metric(
        name="custom_other_output", results=results, dependencies=[table],
        planned_outputs=results.tables.costs().planned_outputs, query={},
        compute=lambda: pl.DataFrame(),
    )
    assert SimulationRunner._capturable_tables(inconsistent) is None
    assert SimulationRunner._final_requirements([inconsistent], 2) == (True, True)


def test_results_last_iteration_uses_run_parameters(tmp_path, monkeypatch):
    """Check the last iteration comes from parameters.run."""
    results = _results(tmp_path, replication=0)

    assert results.last_iteration == 2


def test_result_declaration_does_not_run_coordinated_simulation(tmp_path):
    """Let the simulation runner open its resolver before any simulation starts."""
    results = _results(tmp_path, replication=0)

    def unexpected_execution():
        raise AssertionError("Declaring a result must not execute the simulation.")

    results.first_run.pooled_run = SimpleNamespace(get=unexpected_execution)
    results.tables.plan_steps(steps="last")
    results.tables.plan_steps(steps="all")
    results.metrics.trip_count(by_variable="mode")


def test_result_declaration_rejects_unavailable_steps(tmp_path):
    results = _results(tmp_path, replication=0)
    with pytest.raises(ValueError, match=r"maximum of 2.*\[3\]"):
        results.tables.plan_steps(steps=[1, 3])
    with pytest.raises(ValueError, match=r"maximum of 2.*\[3\]"):
        results.metrics.trip_count(steps=3)
    with pytest.raises(TypeError, match="integer"):
        results.tables.plan_steps(steps=True)


def test_public_table_rejects_unknown_projected_columns(tmp_path):
    results = _results(tmp_path, replication=0)
    request = results.tables.plan_steps(columns=["scenario", "modde"])
    with pytest.raises(ValueError, match="modde"):
        resolve_for_test(request)


def test_explain_describes_cohort_and_outputs_without_running(tmp_path, monkeypatch):
    monkeypatch.delenv("MOBILITY_TEMPORARY_DISK_LIMIT_BYTES", raising=False)
    results = _results(tmp_path, scenarios=["default", "test"])
    metric = results.metrics.trip_count(by_variable="mode", steps="all")
    table = results.tables.plan_steps(steps=1, columns=["scenario", "mode"])

    def unexpected_execution(*args, **kwargs):
        raise AssertionError("Explaining a request must not run the model.")

    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", unexpected_execution)
    description = results.explain(trips=metric, steps=table)
    assert [lane["replication"] for lane in description["lanes"]] == [0, 1]
    assert {member["scenario"] for member in description["lanes"][0]["cohort"]} == {"default", "test"}
    assert description["outputs"]["trips"]["steps"] == [1, 2]
    assert description["outputs"]["trips"]["cache"] == "needs computation"
    assert description["outputs"]["steps"]["columns"] == ["scenario", "mode"]
    assert description["outputs"]["steps"]["cache"] == "transient"
    assert description["lanes"][0]["computations"] == [
        "Prepare inputs and initial cohort state",
        "Advance the cohort through step 2, using valid checkpoints when available",
    ]
    assert description["lanes"][0]["step_outputs"] == {1: ["trips", "steps"], 2: ["trips"]}
    assert description["temporary_storage"]["limit_bytes"] is None
    assert "Polars spill" in description["temporary_storage"]["note"]
    assert "not tracked" in description["temporary_storage"]["note"]


def test_explain_reports_existing_metric_cache(tmp_path, monkeypatch):
    results = _results(tmp_path, replication=0)
    metric = results.metrics.trip_count(by_variable="mode")
    resolve_for_test(metric)

    def unexpected_execution(*args, **kwargs):
        raise AssertionError("Explaining a cache must not execute its inputs.")

    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", unexpected_execution)
    description = results.explain(trips=metric)
    assert description["outputs"]["trips"]["cache"] == "valid"
    assert description["simulation"] == "No simulation is required for these cached outputs."
    assert description["lanes"][0]["computations"] == []
    assert description["lanes"][0]["step_outputs"] == {}
    table = results.tables.plan_steps(steps=1, columns=["scenario", "mode"])
    mixed = results.explain(trips=metric, steps=table)
    assert mixed["lanes"][0]["step_outputs"] == {1: ["steps"]}
    assert mixed["lanes"][0]["computations"]
    metric.hash_path.write_text("outdated")
    assert results.explain(trips=metric)["outputs"]["trips"]["cache"] == "needs computation"


def test_demand_groups_only_preserve_scope_without_running_steps(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])

    def unexpected_simulation(*args, **kwargs):
        raise AssertionError("Demand groups do not require simulation steps.")

    for context in results.run_contexts:
        context.run.pooled_run = SimpleNamespace(
            _advance_pooled_run_step=unexpected_simulation, _is_running=False,
        )
    request = results.tables.demand_groups(steps="all", columns=[
        "scenario", "replication", "step", "demand_group_id"
    ])
    assert "No simulation" in results.explain(groups=request)["simulation"]
    assert results.explain(groups=request)["lanes"][0]["computations"] == []
    table = results.get_all(groups=request)["groups"]
    scopes = table.collect().select("scenario", "replication", "step").unique()
    table.close()
    assert set(scopes.iter_rows()) == {
        (scenario, replication, step)
        for scenario in ("default", "test")
        for replication in (0, 1)
        for step in (1, 2)
    }
    reference = _FakeLazyFrameAsset(
        base_folder=tmp_path, name="group-reference", frame=pl.DataFrame({"factor": [2]}),
    )
    custom = Metric(
        name="custom_group_count", results=results, dependencies=[request, reference],
        planned_outputs=request.planned_outputs, query={},
        compute=lambda: resolve_for_test(request).group_by(["scenario", "replication", "step"]).len()
        .join(resolve_for_test(reference), how="cross"),
    )
    assert "No simulation" in results.explain(groups=request, custom=custom)["simulation"]
    values = results.get_all(groups=request, custom=custom)
    expected = (values["groups"].collect().group_by(["scenario", "replication", "step"]).len()
                .with_columns(factor=pl.lit(2, dtype=pl.Int64)))
    assert_frame_equal(values["custom"].sort(expected.columns), expected.sort(expected.columns))
    values["groups"].close()


def test_opportunities_need_only_initial_state(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])

    def unexpected_simulation(*args, **kwargs):
        raise AssertionError("Opportunities do not require simulation steps.")

    for context in results.run_contexts:
        context.run.pooled_run = SimpleNamespace(
            _advance_pooled_run_step=unexpected_simulation, _is_running=False,
        )
    request = results.tables._table("opportunities", iterations="last")
    description = results.explain(opportunities=request)
    assert "No simulation" in description["simulation"]
    assert all(lane["final_costs"] == "not needed" for lane in description["lanes"])
    assert SimulationRunner._final_requirements([request], 2) == (False, False)
    table = results.get_all(opportunities=request)["opportunities"]
    actual = table.collect()
    assert set(actual.select("scenario", "replication", "step").unique().iter_rows()) == {
        (scenario, replication, 2)
        for scenario in ("default", "test")
        for replication in (0, 1)
    }
    table.close()


@pytest.mark.parametrize("failure", ["write", "publish", "after_publish"])
def test_failed_metric_publication_preserves_existing_cache(tmp_path, monkeypatch, failure):
    """A failed replacement must not leave a partial metric for other readers."""
    results = _results(tmp_path, replication=0)
    metric = results.metrics.trip_count(by_variable="mode")
    value = resolve_for_test(metric)
    original_file = metric.cache_path.read_bytes()
    original_hash = metric.hash_path.read_bytes()
    metric.set_precomputed_value(value)

    if failure == "write":
        def fail_write(frame, path, *args, **kwargs):
            Path(path).write_bytes(b"partial parquet")
            raise OSError("write failed")
        monkeypatch.setattr(pl.DataFrame, "write_parquet", fail_write)
    elif failure == "publish":
        def fail_publish(*args):
            raise OSError("publish failed")
        monkeypatch.setattr("mobility.trips.group_day_trips.results.assets.metric.os.replace", fail_publish)
    else:
        replace = os.replace
        def interrupt_after_publish(*args):
            replace(*args)
            raise KeyboardInterrupt()
        monkeypatch.setattr("mobility.trips.group_day_trips.results.assets.metric.os.replace", interrupt_after_publish)

    with pytest.raises(KeyboardInterrupt if failure == "after_publish" else OSError):
        metric.create_and_get_asset()
    if failure != "after_publish":
        assert metric.cache_path.read_bytes() == original_file
    if failure == "write":
        assert metric.hash_path.read_bytes() == original_hash
    else:
        assert not metric.hash_path.exists()
    assert not list(metric.cache_path.parent.glob(f".{metric.cache_path.name}.*.tmp"))


def test_trip_count_metrics_keep_selected_iterations(tmp_path, monkeypatch):
    """Check that metric tables keep iteration when several iterations are selected."""
    results = _results(tmp_path, replication=0)

    trip_count = resolve_for_test(results.metrics.trip_count(
        by_variable="mode",
        steps=[1, 2],
    )).sort(["step", "mode"])

    assert trip_count["step"].to_list() == [1, 1, 2, 2]
    assert trip_count["trip_count"].to_list() == pytest.approx([2.0, 1.0, 2.0, 1.0])


@pytest.mark.parametrize("per_person", [False, True])
def test_trip_count_reduces_live_tables_without_resolving_assets(tmp_path, monkeypatch, per_person):
    """A runner can reduce the same tables while a simulation step is live."""
    from mobility.trips.group_day_trips.results.assets.trip_metrics import TripCountMetric

    results = _results(tmp_path, replication=0)
    metric = TripCountMetric(
        plan_steps=results.tables.plan_steps(steps=2), demand_groups=results.tables.demand_groups(steps=2),
        transport_zones=results.transport_zones,
        output_column="trip_count", group_columns=["mode"], per_person=per_person,
    )
    with asset_resolution_context():
        plan_steps = resolve_for_test(metric.plan_steps)
        demand_groups = resolve_for_test(metric.demand_groups)
        expected = metric.create_and_get_asset()

    def unexpected_get():
        raise AssertionError("Reducing live tables must not resolve the run again.")

    monkeypatch.setattr(metric.plan_steps, "_get", unexpected_get)
    monkeypatch.setattr(metric.demand_groups, "_get", unexpected_get)
    actual = metric.reduce_tables(plan_steps, demand_groups)
    assert_frame_equal(actual, expected)


def test_iteration_trip_count_can_group_by_home_zone_from_demand_groups(tmp_path, monkeypatch):
    """Check saved iteration plan steps can use resident zone columns from demand groups."""
    results = _results(tmp_path, replication=0)

    trip_count = resolve_for_test(results.metrics.trip_count(
        by_zone="home_zone",
        inner_zone_residents_only=True,
        steps=[1, 2],
    )).sort(["step", "home_zone_id"])

    assert trip_count["step"].to_list() == [1, 1, 2, 2]
    assert trip_count["home_zone_id"].to_list() == ["z1", "z2", "z1", "z2"]
    assert trip_count["trip_count"].to_list() == pytest.approx([2.0, 1.0, 2.0, 1.0])


def test_iteration_travel_metrics_can_group_by_demand_group_columns(tmp_path, monkeypatch):
    """Check saved iteration travel metrics can use columns stored on demand groups."""
    results = _results(tmp_path, replication=0)

    distance = resolve_for_test(results.metrics.travel_distance(
        by_zone="home_zone",
        steps=[1, 2],
    )).sort(["step", "home_zone_id"])
    time = resolve_for_test(results.metrics.travel_time(
        by_variable="csp",
        steps=[1, 2],
    )).sort(["step", "csp"])

    assert distance["home_zone_id"].to_list() == ["z1", "z2", "z1", "z2"]
    assert distance["travel_distance"].to_list() == pytest.approx([10.0, 2.5, 20.0, 5.0])
    assert time["csp"].to_list() == ["retired", "worker", "retired", "worker"]
    assert time["travel_time"].to_list() == pytest.approx([0.5, 2.0, 0.5, 2.0])


def test_iteration_emissions_use_quantity_stored_on_plan_steps(tmp_path, monkeypatch):
    """Check saved iteration emissions do not need iteration-scoped cost tables."""
    results = _results(tmp_path, replication=0)

    emissions = resolve_for_test(results.metrics.ghg_emissions(
        by_variable="mode",
        steps=[1, 2],
    )).sort(["step", "mode"])

    assert emissions["step"].to_list() == [1, 1, 2, 2]
    assert emissions["mode"].to_list() == ["car", "walk", "car", "walk"]
    assert emissions["ghg_emissions"].to_list() == pytest.approx([2.0, 0.5, 2.0, 0.5])


def test_iteration_emissions_can_join_saved_iteration_costs(tmp_path, monkeypatch):
    """Check emissions can use saved iteration costs when plan steps are narrow."""
    results = _results(tmp_path, replication=0)
    for run_context in results.run_contexts:
        run_context.run._iteration_plan_steps = {
            iteration: plan_steps.drop("ghg_emissions_per_trip")
            for iteration, plan_steps in run_context.run._iteration_plan_steps.items()
        }

    emissions = resolve_for_test(results.metrics.ghg_emissions(
        by_variable="mode",
        steps=[1, 2],
    )).sort(["step", "mode"])

    assert emissions["step"].to_list() == [1, 1, 2, 2]
    assert emissions["mode"].to_list() == ["car", "walk", "car", "walk"]
    assert emissions["ghg_emissions"].to_list() == pytest.approx([2.0, 0.5, 2.0, 0.5])


def test_iteration_final_state_metrics_use_demand_group_columns(tmp_path, monkeypatch):
    """Check saved iteration final-state metrics can join demand-group dimensions."""
    results = _results(tmp_path, replication=0)

    immobility = resolve_for_test(results.metrics.immobility(
        steps=[1, 2],
    )).sort(["step", "csp"])
    demand_group = resolve_for_test(results.metrics.trip_count_by_demand_group(
        steps=[1, 2],
    )).sort(
        ["step", "home_zone_id"]
    )

    assert immobility["step"].to_list() == [1, 1, 2, 2]
    assert immobility["csp"].to_list() == ["retired", "worker", "retired", "worker"]
    assert immobility["p_immobility"].to_list() == pytest.approx([0.0, 0.0, 0.0, 0.0])
    assert demand_group["home_zone_id"].to_list() == ["z1", "z2", "z1", "z2"]
    assert demand_group["n_cars"].to_list() == ["1", "0", "1", "0"]
    assert demand_group["n_trips_per_person"].to_list() == pytest.approx([1.0, 1.0, 1.0, 1.0])


def test_compact_trip_count_api_handles_absolute_per_person_and_share(tmp_path, monkeypatch):
    """Check trip count normalization is controlled by normalize_by."""
    results = _results(tmp_path)

    absolute = resolve_for_test(results.metrics.trip_count(by_variable="mode")).sort("mode")
    per_person = resolve_for_test(results.metrics.trip_count(by_variable="mode", normalize_by="person_count", normalize_scope="study_area")).sort("mode")
    share = resolve_for_test(results.metrics.trip_count(by_variable="mode", normalize_by="metric_total", normalize_scope="study_area")).sort("mode")

    assert absolute["trip_count"].to_list() == pytest.approx([2.0, 1.0])
    assert per_person["trip_count_per_person"].to_list() == pytest.approx([2.0 / 3.0, 1.0 / 3.0])
    assert share["trip_count_share"].to_list() == pytest.approx([2.0 / 3.0, 1.0 / 3.0])


def test_metrics_can_group_by_origin_and_destination_zone(tmp_path, monkeypatch):
    """Check explicit zone dimensions select the matching plan-step zone id."""
    results = _results(tmp_path)

    by_origin = resolve_for_test(results.metrics.trip_count(by_zone="origin_zone")).sort("origin_zone_id")
    by_destination = resolve_for_test(results.metrics.trip_count(by_zone="destination_zone")).sort("destination_zone_id")

    assert by_origin["origin_zone_id"].to_list() == ["z1", "z2"]
    assert by_origin["trip_count"].to_list() == pytest.approx([2.0, 1.0])
    assert by_destination["destination_zone_id"].to_list() == ["z3", "z4"]
    assert by_destination["trip_count"].to_list() == pytest.approx([2.0, 1.0])


def test_metrics_can_group_by_origin_destination_pairs(tmp_path, monkeypatch):
    """Check multiple zone dimensions return OD contribution tables."""
    results = _results(tmp_path)

    od_trips = resolve_for_test(results.metrics.trip_count(
        by_zone=["origin_zone", "destination_zone"],
    )).sort("origin_zone_id")
    od_distance = resolve_for_test(results.metrics.travel_distance(
        by_zone=["origin_zone", "destination_zone"],
    )).sort("origin_zone_id")

    assert od_trips["origin_zone_id"].to_list() == ["z1", "z2"]
    assert od_trips["destination_zone_id"].to_list() == ["z3", "z4"]
    assert od_trips["trip_count"].to_list() == pytest.approx([2.0, 1.0])
    assert od_distance["travel_distance"].to_list() == pytest.approx([30.0, 6.0])


def test_multi_zone_grouping_rejects_normalization(tmp_path, monkeypatch):
    """Check OD contributions stay absolute until normalization semantics are explicit."""
    results = _results(tmp_path)

    with pytest.raises(ValueError, match="Normalization is not supported"):
        results.metrics.trip_count(
            by_zone=["origin_zone", "destination_zone"],
            normalize_by="metric_total",
            normalize_scope="study_area",
        )

    with pytest.raises(ValueError, match="duplicate"):
        results.metrics.trip_count(by_zone=["origin_zone", "origin_zone"])


def test_zone_person_count_normalization_aligns_zone_id_types(tmp_path, monkeypatch):
    """Check zone normalization works when run tables store zone ids differently."""

    def run(
        day_type: str,
        *,
        scenario: str | None = None,
        sensitivity_case=None,
        replication: int = 0,
    ):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        demand_groups = pl.DataFrame(
            {
                "home_zone_id": ["1", "2"],
                "csp": ["worker", "retired"],
                "n_persons": [2.0, 1.0],
            }
        )
        plan_steps = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "activity_seq_id": [1, 1],
                "home_zone_id": [1, 2],
                "csp": ["worker", "retired"],
                "from": [1, 2],
                "to": [3, 4],
                "mode": ["car", "walk"],
                "distance": [10.0, 5.0],
                "time": [1.0, 0.5],
                "n_persons": [2.0, 1.0],
            }
        )
        return _FakeRun(
            base_folder=tmp_path,
            name=f"{scenario}-{day_type}-{replication}",
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            costs=pl.DataFrame({"from": [], "to": [], "mode": []}),
            iteration_metrics=pl.DataFrame({"step": [1], "total_loss": [0.0]}),
        )

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    metric = resolve_for_test(results.metrics.trip_count(
        by_zone="home_zone",
        normalize_by="person_count",
        normalize_scope="zone",
    )).sort("home_zone_id")

    assert metric["home_zone_id"].to_list() == ["1", "2"]
    assert metric["trip_count_per_person"].to_list() == pytest.approx([1.0, 1.0])


def test_metrics_can_filter_to_inner_zone_residents(tmp_path, monkeypatch):
    """Check metrics can ignore residents whose home zone is outside the inner area."""

    class TransportZonesWithOuterZone(_FakeTransportZones):
        """Fake zones where one resident home zone is outside the inner area."""

        def __init__(self, *, base_folder: Path) -> None:
            super().__init__(base_folder=base_folder)
            self.frame["is_inner_zone"] = [True, False]

    def run(
        day_type: str,
        *,
        scenario: str | None = None,
        sensitivity_case=None,
        replication: int = 0,
    ):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        transport_zones = TransportZonesWithOuterZone(base_folder=tmp_path)
        demand_groups = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "n_persons": [2.0, 1.0],
            }
        )
        plan_steps = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "activity_seq_id": [1, 1],
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "from": ["z1", "z2"],
                "to": ["z3", "z4"],
                "mode": ["car", "walk"],
                "activity": ["work", "shop"],
                "distance": [10.0, 5.0],
                "time": [1.0, 0.5],
                "n_persons": [2.0, 1.0],
            }
        )
        return _FakeRun(
            base_folder=tmp_path,
            name=f"{scenario}-{day_type}-{replication}",
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            costs=pl.DataFrame(
                {
                    "from": ["z1", "z2"],
                    "to": ["z3", "z4"],
                    "mode": ["car", "walk"],
                    "cost": [2.0, 1.0],
                    "ghg_emissions_per_trip": [1.0, 0.5],
                }
            ),
            iteration_metrics=pl.DataFrame({"step": [1], "total_loss": [0.0]}),
            transport_zones=transport_zones,
        )

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    trips = resolve_for_test(results.metrics.trip_count(
        by_zone=["origin_zone", "destination_zone"],
        inner_zone_residents_only=True,
    ))
    distance = resolve_for_test(results.metrics.travel_distance(
        normalize_by="person_count",
        normalize_scope="study_area",
        inner_zone_residents_only=True,
    ))

    assert trips["origin_zone_id"].to_list() == ["z1"]
    assert trips["destination_zone_id"].to_list() == ["z3"]
    assert trips["trip_count"].to_list() == pytest.approx([2.0])
    assert distance["travel_distance_per_person"].to_list() == pytest.approx([10.0])


def test_compact_travel_distance_api_uses_public_travel_distance_name(tmp_path, monkeypatch):
    """Check travel distance replaces the old distance public name."""
    results = _results(tmp_path)

    by_mode = resolve_for_test(results.metrics.travel_distance(by_variable="mode", normalize_by="person_count", normalize_scope="study_area")).sort("mode")
    by_mode_from_generic_metric = resolve_for_test(results.metrics.metric(
        "travel_distance",
        by_variable="mode",
        normalize_by="person_count",
        normalize_scope="study_area",
    )).sort("mode")
    by_csp = resolve_for_test(results.metrics.travel_distance(
        by_variable="csp",
        normalize_by="person_count",
        normalize_scope="study_area",
    )).sort("csp")
    total = resolve_for_test(results.metrics.travel_distance())

    assert "travel_distance_per_person" in by_mode.columns
    assert by_mode["travel_distance_per_person"].to_list() == pytest.approx([10.0, 2.0])
    assert by_mode_from_generic_metric.equals(by_mode)
    assert by_csp["travel_distance_per_person"].to_list() == pytest.approx([2.0, 10.0])
    assert total["travel_distance"].to_list() == pytest.approx([36.0])


def test_compact_time_cost_and_emissions_metrics(tmp_path, monkeypatch):
    """Check non-trip quantities use the same compact metric API."""
    results = _results(tmp_path)

    travel_time = resolve_for_test(results.metrics.travel_time(normalize_by="person_count", normalize_scope="study_area"))
    cost = resolve_for_test(results.metrics.cost(normalize_by="person_count", normalize_scope="study_area"))
    emissions = resolve_for_test(results.metrics.ghg_emissions(normalize_by="person_count", normalize_scope="study_area"))

    assert travel_time["travel_time_per_person"].to_list() == pytest.approx([3.6 / 3.0])
    assert cost["cost_per_person"].to_list() == pytest.approx([(5.0 / 3.0 + 11.0 / 3.0) / 2.0])
    assert emissions["ghg_emissions_per_person"].to_list() == pytest.approx([(2.5 / 3.0 + 5.0 / 3.0) / 2.0])


def test_weighted_metrics_count_zero_trip_groups_in_each_replication(tmp_path, monkeypatch):
    """Check weighted metrics treat missing replication/group rows as zero."""
    base_factory = _run_factory(tmp_path)

    def run(day_type: str, *, scenario=None, sensitivity_case=None, replication: int = 0):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        run_asset = base_factory(
            day_type,
            scenario=scenario,
            sensitivity_case=sensitivity_case,
            replication=replication,
        )
        if replication == 1:
            run_asset.frames["plan_steps"] = run_asset.frames["plan_steps"].with_columns(
                pl.when(pl.col("home_zone_id") == "z2")
                .then(pl.lit(0))
                .otherwise(pl.col("activity_seq_id"))
                .alias("activity_seq_id")
            )
        return run_asset

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=2,
    )

    distance = resolve_for_test(results.metrics.travel_distance(by_zone="home_zone")).sort("home_zone_id")

    assert distance["home_zone_id"].to_list() == ["z1", "z2"]
    assert distance["travel_distance"].to_list() == pytest.approx([30.0, 2.5])
    assert distance["travel_distance_std"].to_list() == pytest.approx([14.1421356237, 3.5355339059])
    assert distance["n_replications"].to_list() == [2, 2]


def test_compact_metrics_can_filter_demand_groups(tmp_path, monkeypatch):
    """Check metrics can focus on selected resident home zones or CSPs."""
    results = _results(tmp_path)

    z1_trips = resolve_for_test(results.metrics.trip_count(by_variable="mode", home_zone_ids="z1")).sort("mode")
    worker_distance = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        normalize_by="person_count",
        normalize_scope="study_area",
        csp="worker",
    )).sort("mode")
    selected_emissions = resolve_for_test(results.metrics.ghg_emissions(
        by_variable="mode",
        home_zone_ids=["z1"],
        csp=["worker"],
    )).sort("mode")
    walk_trips = resolve_for_test(results.metrics.trip_count(by_variable="mode", modes="walk")).sort("mode")
    selected_mode_distance = resolve_for_test(results.metrics.travel_distance(modes=["walk"])).sort("scenario")

    assert z1_trips["mode"].to_list() == ["car"]
    assert z1_trips["trip_count"].to_list() == pytest.approx([2.0])
    assert worker_distance["mode"].to_list() == ["car"]
    assert worker_distance["travel_distance_per_person"].to_list() == pytest.approx([15.0])
    assert selected_emissions["mode"].to_list() == ["car"]
    assert selected_emissions["ghg_emissions"].to_list() == pytest.approx([3.0])
    assert walk_trips["mode"].to_list() == ["walk"]
    assert walk_trips["trip_count"].to_list() == pytest.approx([1.0])
    assert selected_mode_distance["travel_distance"].to_list() == pytest.approx([6.0])

    integer_zone_frame = pl.DataFrame({"home_zone_id": [1, 2], "n_persons": [1.0, 2.0]}).lazy()
    filtered_integer_zone = GroupDayTripsResultMetrics._filter_demand_group_rows(
        integer_zone_frame,
        home_zone_ids=1,
        csp=None,
    ).collect()
    assert filtered_integer_zone["home_zone_id"].to_list() == [1]


def test_compact_metric_filters_are_not_available_with_external_reference(tmp_path, monkeypatch):
    """Check demand-group filters are not mixed with external survey references."""
    results = _results(tmp_path)

    with pytest.raises(ValueError, match="External references"):
        results.metrics.trip_count(by_variable="mode", home_zone_ids="z1", reference="external")


def test_compact_metric_call_reuses_one_asset_resolver(tmp_path, monkeypatch):
    """Check one public metric query shares asset graph work across sibling assets."""
    results = _results(tmp_path)
    resolver_ids = []
    original_get_dependency_graph = AssetResolver._get_dependency_graph

    def record_resolver(self, *args, **kwargs):
        resolver_ids.append(id(self))
        return original_get_dependency_graph(self, *args, **kwargs)

    monkeypatch.setattr(AssetResolver, "_get_dependency_graph", record_resolver)

    resolve_for_test(results.metrics.trip_count(
        by_variable="activity",
        normalize_by="person_count",
        normalize_scope="study_area",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference="external",
        reference_view="values",
    ))

    assert resolver_ids
    assert len(set(resolver_ids)) == 1


def test_scoped_run_table_does_not_depend_on_full_run_asset(tmp_path):
    """Check result tables validate compact run outputs, not the full run DAG."""
    results = _results(tmp_path)

    graph = build_asset_graph(
        results.metrics._table("plan_steps"),
        include_root=True,
        file_assets_only=True,
        include_node_data=False,
    )

    assert not any(isinstance(asset, _FakeRun) for asset in graph.nodes)


def test_metric_projection_accepts_plan_steps_without_demand_group_id(tmp_path):
    """Check projected final plan steps can use direct home-zone columns."""
    transport_zones = _FakeTransportZones(base_folder=tmp_path)
    reference_plan_steps = _FakeLazyFrameAsset(
        base_folder=tmp_path,
        name="reference_plan_steps_direct_home_zone",
        frame=pl.DataFrame(
            {
                "home_zone_id": ["z1", "z2"],
                "activity_seq_id": [1, 1],
                "mode": ["car", "walk"],
                "n_persons": [2.0, 1.0],
            }
        ),
    )

    def run(day_type: str, *, scenario=None, sensitivity_case=None, replication: int = 0):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        plan_steps = pl.DataFrame(
            {
                "activity_seq_id": [1, 1],
                "home_zone_id": ["z1", "z2"],
                "from": ["z1", "z2"],
                "to": ["z3", "z4"],
                "mode": ["car", "walk"],
                "n_persons": [2.0, 1.0],
            }
        )
        demand_groups = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "home_zone_id": ["z1", "z2"],
                "n_persons": [2.0, 1.0],
            }
        )
        return _FakeRun(
            base_folder=tmp_path,
            name=f"direct_home_zone_{scenario or 'default'}_{day_type}_{replication}",
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            costs=pl.DataFrame({"from": ["z1", "z2"], "to": ["z3", "z4"], "mode": ["car", "walk"]}),
            opportunities=pl.DataFrame(),
            iteration_metrics=pl.DataFrame(),
            reference_plan_steps=reference_plan_steps,
            transport_zones=transport_zones,
        )

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    metric = resolve_for_test(results.metrics.trip_count(
        by_variable="mode",
        by_zone="home_zone",
        normalize_by="metric_total",
        normalize_scope="zone",
        inner_zone_residents_only=True,
    )).sort(["home_zone_id", "mode"])

    assert metric["home_zone_id"].to_list() == ["z1", "z2"]
    assert metric["trip_count_share"].to_list() == pytest.approx([1.0, 1.0])


def test_results_expose_unsupported_survey_demand_mass(tmp_path):
    """Check the results API returns the reference asset's unsupported demand mass."""
    results = _results(tmp_path)
    reference_steps = results.survey_reference_plan_steps
    reference_steps.unsupported_demand_mass = 25.0

    assert results.unsupported_survey_demand_mass == 25.0


def test_metrics_can_include_survey_reference(tmp_path, monkeypatch):
    """Check supported quantities can opt into external references."""
    results = _results(tmp_path)

    distance = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
    )).sort("mode")
    share = resolve_for_test(results.metrics.trip_count(
        by_variable="mode",
        normalize_by="metric_total", normalize_scope="study_area",
        reference="external",
    )).sort("mode")
    overall = resolve_for_test(results.metrics.travel_time(
        normalize_by="person_count",
        normalize_scope="study_area",
        reference="external",
    ))
    trip_count = resolve_for_test(results.metrics.trip_count(
        normalize_by="person_count",
        normalize_scope="study_area",
        reference="external",
    ))
    trip_count_values = resolve_for_test(results.metrics.trip_count(
        by_variable="mode",
        reference="external",
        reference_view="values",
    )).sort(["series", "mode"])
    trip_count_without_reference = resolve_for_test(results.metrics.trip_count(
        normalize_by="person_count",
        normalize_scope="study_area",
    ))
    inner_zone_reference_plot = resolve_for_test(results.metrics.trip_count(
        by_variable="mode",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference="external",
    ))
    reference_values_plot = resolve_for_test(results.metrics.trip_count(
        by_variable="activity",
        output="plot",
        reference="external",
        reference_view="values",
    ))

    assert "country" not in distance.columns
    assert distance["travel_distance_per_person"].to_list() == pytest.approx([10.0, 2.0])
    assert distance["travel_distance_per_person_reference"].to_list() == pytest.approx([16.0 / 3.0, 4.0 / 3.0])
    assert share["trip_count_share_reference"].to_list() == pytest.approx([2.0 / 3.0, 1.0 / 3.0])
    assert overall["travel_time_per_person_reference"].to_list() == pytest.approx([1.0])
    assert trip_count["trip_count_per_person"].to_list() == pytest.approx(
        trip_count_without_reference["trip_count_per_person"].to_list()
    )
    assert trip_count["trip_count_per_person_reference"].to_list() == pytest.approx([1.0])
    assert trip_count_values["series"].to_list() == ["model", "model", "reference", "reference"]
    assert trip_count_values["reference_source"].to_list() == [None, None, "survey", "survey"]
    assert trip_count_values["trip_count"].to_list() == pytest.approx([2.0, 1.0, 2.0, 1.0])
    assert isinstance(inner_zone_reference_plot, BaseFigure)
    reference_traces = [
        trace
        for trace in reference_values_plot.data
        if trace.name == "Reference"
    ]
    assert len(reference_traces) == 1
    assert reference_traces[0].marker.color == "#8A8F98"
    assert "pattern" not in reference_traces[0].marker.to_plotly_json()


def test_external_reference_person_count_uses_reference_population(tmp_path, monkeypatch):
    """Check external per-person metrics use the population represented by the reference."""

    class TransportZonesWithOuterZone(_FakeTransportZones):
        """Fake zones where one model home zone is outside the reference area."""

        def __init__(self, *, base_folder: Path) -> None:
            super().__init__(base_folder=base_folder)
            self.frame["is_inner_zone"] = [True, False]

    transport_zones = TransportZonesWithOuterZone(base_folder=tmp_path)
    reference_plan_steps = _FakeLazyFrameAsset(
        base_folder=tmp_path,
        name="outer_scope_reference_plan_steps",
        frame=pl.DataFrame(
            {
                "activity_seq_id": [1, 1, 1],
                "individual_id": [1, 2, 3],
                "day_id": [10, 20, 30],
                "home_zone_id": ["z1", "z1", "z2"],
                "country": ["fr", "fr", "fr"],
                "activity": ["work", "work", "shop"],
                "mode": ["car", "car", "walk"],
                "travel_time": [1.0, 1.0, 1.0],
                "distance": [8.0, 8.0, 4.0],
                "n_persons": [2.0, 2.0, 8.0],
            }
        ),
    )

    reference_plan_steps.population_coverage = pl.DataFrame(
        {"home_zone_id": ["z1", "z2"], "support": ["uncovered", "uncovered"],
         "n_persons": [1.0, 100.0]}
    )

    def run(
        day_type: str,
        *,
        scenario: str | None = None,
        sensitivity_case=None,
        replication: int = 0,
    ):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        demand_groups = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "n_persons": [2.0, 8.0],
            }
        )
        plan_steps = pl.DataFrame(
            {
                "demand_group_id": [1, 2],
                "activity_seq_id": [1, 1],
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "from": ["z1", "z2"],
                "to": ["z3", "z4"],
                "mode": ["car", "walk"],
                "activity": ["work", "shop"],
                "distance": [10.0, 5.0],
                "time": [1.0, 0.5],
                "n_persons": [2.0, 8.0],
            }
        )
        return _FakeRun(
            base_folder=tmp_path,
            name=f"{scenario}-{day_type}-{replication}",
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            costs=pl.DataFrame({"from": [], "to": [], "mode": []}),
            iteration_metrics=pl.DataFrame({"step": [1], "total_loss": [0.0]}),
            reference_plan_steps=reference_plan_steps,
            transport_zones=transport_zones,
        )

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    with pytest.warns(UserWarning, match="does not cover 1 people in inner zones"):
        trip_count = resolve_for_test(results.metrics.trip_count(
            normalize_by="person_count",
            normalize_scope="study_area",
            reference="external",
        ))

    assert trip_count["trip_count_per_person"].to_list() == pytest.approx([1.0])
    assert trip_count["trip_count_per_person_reference"].to_list() == pytest.approx([1.0])


def test_metrics_can_use_scenario_reference(tmp_path, monkeypatch):
    """Check metric tables can compare scenarios without keeping reference rows."""
    results = _results(tmp_path, scenarios=["default", "test"])

    distance = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
    )).sort("mode")

    assert distance["scenario"].to_list() == ["test", "test"]
    assert distance["mode"].to_list() == ["car", "walk"]
    assert distance["reference_source"].to_list() == ["scenario:default", "scenario:default"]
    assert distance["travel_distance"].to_list() == pytest.approx([36.0, 9.0])
    assert distance["travel_distance_reference"].to_list() == pytest.approx([30.0, 6.0])
    assert distance["gap"].to_list() == pytest.approx([6.0, 3.0])
    assert distance["gap_std"].to_list() == pytest.approx([0.0, 0.0])
    assert distance["relative_gap"].to_list() == pytest.approx([0.225, 0.5142857142857142])

    distance_values = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
        reference_view="values",
    )).sort(["series", "scenario", "mode"])

    assert distance_values["scenario"].to_list() == ["test", "test", "default", "default"]
    assert distance_values["series"].to_list() == ["model", "model", "reference", "reference"]
    assert distance_values["reference_source"].to_list() == [
        None,
        None,
        "scenario:default",
        "scenario:default",
    ]
    assert distance_values["travel_distance"].to_list() == pytest.approx([36.0, 9.0, 30.0, 6.0])

    emissions_by_home_zone = resolve_for_test(results.metrics.ghg_emissions(
        by_zone="home_zone",
        inner_zone_residents_only=True,
        reference=("scenario", "default"),
    )).sort("home_zone_id")

    assert emissions_by_home_zone["scenario"].to_list() == ["test", "test"]
    assert emissions_by_home_zone["home_zone_id"].to_list() == ["z1", "z2"]
    assert emissions_by_home_zone["ghg_emissions"].to_list() == pytest.approx([3.0, 0.75])
    assert emissions_by_home_zone["ghg_emissions_reference"].to_list() == pytest.approx([3.0, 0.75])
    assert emissions_by_home_zone["gap"].to_list() == pytest.approx([0.0, 0.0])


def test_scenario_comparison_views_use_the_same_last_step_inputs(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    for context in results.run_contexts:
        context.run.frames["plan_steps"] = context.run.frames["plan_steps"].with_columns(
            (pl.col("distance") * 10).alias("distance")
        )
    options = dict(by_variable="mode", reference=("scenario", "default"))
    gaps = resolve_for_test(results.metrics.travel_distance(**options)).sort("mode")
    values = resolve_for_test(results.metrics.travel_distance(**options, reference_view="values"))
    model = values.filter(pl.col("series") == "model").sort("mode")
    reference = values.filter(pl.col("series") == "reference").sort("mode")
    final = resolve_for_test(results.metrics.travel_distance(by_variable="mode")).filter(
        pl.col("scenario") == "test"
    ).sort("mode")
    assert model["travel_distance"].to_list() == final["travel_distance"].to_list()
    assert model["travel_distance"].to_list() == gaps["travel_distance"].to_list()
    assert reference["travel_distance"].to_list() == gaps["travel_distance_reference"].to_list()
    assert gaps["gap"].to_list() == pytest.approx(
        (model["travel_distance"] - reference["travel_distance"]).to_list()
    )


def test_scenario_values_return_reference_only_once_for_multiple_scenarios(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test", "another"])
    values = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode", reference=("scenario", "default"), reference_view="values",
    ))
    reference = values.filter(pl.col("series") == "reference")
    assert reference.height == reference.select(["scenario", "sensitivity_case", "day_type", "step", "mode"]).unique().height




def test_saved_diagnostic_history_does_not_run_simulation(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.iterations.iterations import Iterations
    from mobility.trips.group_day_trips.evaluation.iteration_metrics import IterationMetricsHistory

    results = _results(tmp_path)
    for context in results.run_contexts:
        iterations = Iterations(run_inputs_hash="saved", is_weekday=True, base_folder=tmp_path)
        row = {name: 3.0 for name in IterationMetricsHistory.schema()}
        row["step"] = 1
        row["trip_count_loss"] = row.pop("trip_count_loss")
        iterations.write_diagnostic(1, row)
        context.run.iterations = iterations
    def reject(*args, **kwargs):
        raise AssertionError("Recorded history must not run a simulation")
    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", reject)
    requests = {
        "loss": results.metrics.calibration_loss(view="history", steps=1),
        "entropy": results.metrics.trip_pattern_entropy(view="history", steps=1),
        "trips": results.metrics.trip_count_distribution(view="history", steps=1),
        "steps": results.tables.step_metrics(steps=1),
    }
    plan = results.explain(**requests)
    assert plan["outputs"]["loss"]["steps"] == [1]
    values = results.get_all(**requests)
    assert values["loss"]["total_loss"].to_list() == [3.0] * len(results.run_contexts)
    assert values["entropy"]["observed_entropy"].to_list() == [3.0] * len(results.run_contexts)
    assert values["trips"]["trip_count_loss"].to_list() == [3.0] * len(results.run_contexts)
    steps = values["steps"].collect()
    assert steps["total_loss"].to_list() == [3.0] * len(results.run_contexts)
    assert steps.columns == [*IterationMetricsHistory.schema(), "scenario", "sensitivity_case", "day_type", "replication"]
    values["steps"].close()


def test_saved_history_does_not_add_steps_to_mixed_simulation(tmp_path):
    from mobility.trips.group_day_trips.iterations.iterations import Iterations
    from mobility.trips.group_day_trips.evaluation.iteration_metrics import IterationMetricsHistory

    results = _results(tmp_path, replication=0)
    run = results.first_run
    run.iterations = Iterations(run_inputs_hash="saved", is_weekday=True, base_folder=tmp_path)
    for step in (1, 2):
        row = {name: 3.0 for name in IterationMetricsHistory.schema()}
        row["step"] = step
        run.iterations.write_diagnostic(step, row)
    seen = []

    class Coordinator(InMemoryAsset):
        def __init__(self):
            super().__init__({"test": "mixed-history"})
            self.parameters = SimpleNamespace(run=SimpleNamespace(n_steps=2),
                                              outputs=SimpleNamespace(checkpoint_each_step=False))
        def _advance_pooled_run_step(self):
            pass
        def get(self, *, step_consumer=None, requirements=None):
            seen.append(requirements.steps)
            for step in (1, 2):
                step_consumer(step, None)
        _get = get

    run.pooled_run = Coordinator()
    values = results.get_all(history=results.metrics.calibration_loss(view="history", steps="all"),
                             trips=results.metrics.trip_count(steps=2))
    assert values["history"]["step"].to_list() == [1, 2]
    assert seen == [frozenset({2})]


def test_scenario_reference_pairs_replications_within_sensitivity_case(tmp_path, monkeypatch):
    """Check scenario deltas do not mix reference runs from other sensitivity cases."""
    base_factory = _run_factory(tmp_path)
    sensitivity_case = SensitivityCase(
        case_id="high_distance",
        parameter_name="distance",
        parameter_label="Distance",
        variation_type="absolute",
        variation_value=100.0,
        variation_label="+100",
    )

    def run(day_type: str, *, scenario: str | None = None, sensitivity_case=None, replication: int = 0):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        run_asset = base_factory(
            day_type,
            scenario=scenario,
            sensitivity_case=sensitivity_case,
            replication=replication,
        )
        if sensitivity_case is not None:
            run_asset.frames["plan_steps"] = run_asset.frames["plan_steps"].with_columns(
                pl.when(pl.col("mode") == "car")
                .then(pl.col("distance") + 100.0)
                .otherwise(pl.col("distance"))
                .alias("distance")
            )
        return run_asset

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios=["default", "test"],
        n_replications=2,
        sensitivity_cases=[None, sensitivity_case],
    )

    distance = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
    )).sort(["sensitivity_case", "mode"])

    assert distance["sensitivity_case"].to_list() == [
        "base",
        "base",
        "high_distance",
        "high_distance",
    ]
    assert distance["mode"].to_list() == ["car", "walk", "car", "walk"]
    assert distance["gap"].to_list() == pytest.approx([6.0, 3.0, 6.0, 3.0])


def test_scenario_reference_compares_missing_dimension_rows_to_zero(tmp_path, monkeypatch):
    """Check scenario gaps keep modes that exist only on one side of the comparison."""
    base_factory = _run_factory(tmp_path)

    def run(day_type: str, *, scenario: str | None = None, sensitivity_case=None, replication: int = 0):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        run_asset = base_factory(
            day_type,
            scenario=scenario,
            sensitivity_case=sensitivity_case,
            replication=replication,
        )
        if scenario == "test":
            run_asset.frames["plan_steps"] = run_asset.frames["plan_steps"].with_columns(
                pl.when(pl.col("home_zone_id") == "z1")
                .then(pl.lit("walk/public_transport/walk"))
                .otherwise(pl.col("mode"))
                .alias("mode")
            )
            run_asset._iteration_plan_steps[2] = run_asset._iteration_plan_steps[2].with_columns(
                pl.when(pl.col("demand_group_id") == 1)
                .then(pl.lit("walk/public_transport/walk"))
                .otherwise(pl.col("mode")).alias("mode")
            )
        return run_asset

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios=["default", "test"],
        n_replications=1,
    )

    trip_count = resolve_for_test(results.metrics.trip_count(
        by_zone="home_zone",
        by_variable="mode",
        reference=("scenario", "default"),
    )).sort(["home_zone_id", "mode"])

    assert trip_count["home_zone_id"].to_list() == ["z1"] * 3 + ["z2"] * 3
    assert trip_count["mode"].to_list() == ["car", "walk", "walk/public_transport/walk"] * 2
    assert trip_count["trip_count"].to_list() == pytest.approx([0.0, 0.0, 2.0, 0.0, 1.0, 0.0])
    assert trip_count["trip_count_reference"].to_list() == pytest.approx([2.0, 0.0, 0.0, 0.0, 1.0, 0.0])
    assert trip_count["gap"].to_list() == pytest.approx([-2.0, 0.0, 2.0, 0.0, 0.0, 0.0])


def test_iteration_metrics_can_use_scenario_reference(tmp_path, monkeypatch):
    """Check scenario references match rows by iteration."""
    results = _results(tmp_path, scenarios=["default", "test"], replication=0)

    distance = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        steps=[1, 2],
        reference=("scenario", "default"),
    )).sort(["step", "mode"])

    assert distance["scenario"].to_list() == ["test", "test", "test", "test"]
    assert distance["step"].to_list() == [1, 1, 2, 2]
    assert distance["mode"].to_list() == ["car", "walk", "car", "walk"]
    assert distance["travel_distance"].to_list() == pytest.approx([13.0, 4.0, 26.0, 8.0])
    assert distance["travel_distance_reference"].to_list() == pytest.approx([10.0, 2.5, 20.0, 5.0])
    assert distance["gap"].to_list() == pytest.approx([3.0, 1.5, 6.0, 3.0])

    distance_values_plot = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        steps=[1, 2],
        reference=("scenario", "default"),
        reference_view="values",
        output="plot",
    ))

    assert isinstance(distance_values_plot, BaseFigure)


def test_activity_and_bin_dimensions_are_available(tmp_path, monkeypatch):
    """Check activity, distance bins, and time bins are analysis dimensions."""
    results = _results(tmp_path)

    by_activity = resolve_for_test(results.metrics.travel_distance(
        by_variable="activity",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
    )).sort("activity")
    by_distance_bin = resolve_for_test(results.metrics.trip_count(by_variable="distance_bin")).sort("distance_bin")
    by_time_bin = resolve_for_test(results.metrics.travel_time(
        by_variable="time_bin",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
    ))

    assert by_activity["activity"].to_list() == ["shop", "work"]
    assert by_activity["travel_distance_per_person"].to_list() == pytest.approx([2.0, 10.0])
    assert by_distance_bin["trip_count"].sum() == pytest.approx(3.0)
    assert "travel_time_per_person_reference" in by_time_bin.columns


def test_immobility_and_demand_group_metrics_remain_special_methods(tmp_path, monkeypatch):
    """Check special result products keep their explicit names."""
    results = _results(tmp_path)

    immobility = resolve_for_test(results.metrics.immobility(reference="external")).sort("csp")
    demand_group = resolve_for_test(results.metrics.trip_count_by_demand_group()).sort("home_zone_id")

    assert immobility["p_immobility_reference"].to_list() == pytest.approx([0.1, 0.2])
    assert demand_group["n_trips_per_person"].to_list() == pytest.approx([1.0, 1.0])
    history = resolve_for_test(results.metrics.immobility(reference="external", steps="all"))
    assert history.group_by("step").agg(pl.col("p_immobility_reference").null_count())["p_immobility_reference"].to_list() == [0, 0]
    figure = resolve_for_test(results.metrics.immobility(reference="external", steps=1, output="plot"))
    assert any(trace.name == "Reference" for trace in figure.data)


def test_demand_group_trip_counts_filter_and_plot_inner_zones(tmp_path, monkeypatch):
    results = _results(tmp_path)
    results.transport_zones.frame.loc[1, "is_inner_zone"] = False
    all_groups = resolve_for_test(results.metrics.trip_count_by_demand_group(steps=1))
    inner_groups = resolve_for_test(results.metrics.trip_count_by_demand_group(steps=1, inner_zone_residents_only=True))
    assert set(all_groups["home_zone_id"]) == {"z1", "z2"}
    assert inner_groups["home_zone_id"].to_list() == ["z1"]
    calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")
    resolve_for_test(results.metrics.trip_count_by_demand_group(
        steps=1, inner_zone_residents_only=True, output="plot", mask_outliers=True,
    ))
    plotted = calls[0]["args"][1].sort("home_zone_id")
    assert plotted["home_zone_id"].to_list() == ["z1", "z2"]
    assert plotted["n_trips_per_person"].to_list() == [1.0, 0.0]


def test_demand_group_metric_keeps_groups_and_paired_replications(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsRunParameters

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        runs = {scenario.scenario_id: factory(day_type.value, scenario=scenario.name, replication=replication)
                for scenario in scenarios}
        for run in runs.values():
            run._iteration_plan_steps[1] = run._iteration_plan_steps[1].drop("cost", "ghg_emissions_per_trip")
        return SimpleNamespace(runs=runs)

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=2, seeds=[0, 1])),

    )
    model_batch = batch_for_model(model, {
            "values": day_trip_outputs.demand_group_metric(metric="travel_distance"),
            "delta": day_trip_outputs.demand_group_metric(metric="travel_distance", reference=("scenario", "default")),
            "pairs": day_trip_outputs.demand_group_metric(metric="travel_distance", reference=("scenario", "default"),
                                                           per_replication=True),
            "cost": day_trip_outputs.demand_group_metric(metric="cost", steps=1),
            "emissions": day_trip_outputs.demand_group_metric(metric="ghg_emissions", steps=1),
            "raw": day_trip_outputs.demand_group_metric(metric="travel_distance", per_replication=True),
        })
    values = model_batch.compute()
    groups = values["values"].filter(pl.col("scenario") == "default").sort("home_zone_id")
    assert groups.select("home_zone_id", "csp", "n_cars").rows() == [("z1", "worker", "1"), ("z2", "retired", "0")]
    assert groups["travel_distance_per_person"].to_list() == pytest.approx([15.0, 6.0])
    assert values["delta"].sort("home_zone_id")["gap"].to_list() == pytest.approx([3.0, 3.0])
    assert values["delta"]["n_pairs"].to_list() == [2, 2]
    assert values["pairs"].height == 4
    assert values["cost"].filter(pl.col("scenario") == "default").sort("home_zone_id")["cost_per_person"].to_list() == pytest.approx([3.0, 2.0])
    assert values["emissions"].filter(pl.col("scenario") == "default").sort("home_zone_id")["ghg_emissions_per_person"].to_list() == pytest.approx([1.5, 0.75])
    actual = values["raw"].filter((pl.col("scenario") == "default") & (pl.col("replication") == 0)).select(
        "home_zone_id", "csp", "n_cars", "n_persons", "travel_distance", "travel_distance_per_person",
    ).sort("home_zone_id")
    assert actual.rows() == [("z1", "worker", "1", 2.0, 20.0, 10.0),
                             ("z2", "retired", "0", 1.0, 5.0, 5.0)]


def test_demand_group_comparison_counts_pairs_missing_a_group_on_both_sides(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsRunParameters

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        runs = {scenario.scenario_id: factory(day_type.value, scenario=scenario.name, replication=replication)
                for scenario in scenarios}
        if replication == 0:
            for run in runs.values():
                run.frames["demand_groups"] = run.frames["demand_groups"].filter(pl.col("demand_group_id") == 1)
                run._iteration_plan_steps[2] = run._iteration_plan_steps[2].filter(pl.col("demand_group_id") == 1)
        return SimpleNamespace(runs=runs)

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=2, seeds=[0, 1])),

    )
    model_batch = batch_for_model(model, {"delta": day_trip_outputs.demand_group_metric(reference=("scenario", "default"))})
    group = model_batch.compute()["delta"].filter(pl.col("home_zone_id") == "z2")
    assert group["gap"].to_list() == pytest.approx([1.5])
    assert group["gap_std"].to_list() == pytest.approx([3 / 2**0.5])
    assert group["n_pairs"].to_list() == [2]


def test_configured_immobility_history_and_plot_share_calculation(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[_FakeSurvey()],

    )
    model_batch = batch_for_model(model, {
            "history": day_trip_outputs.immobility(reference="external", steps="all"),
            "table": day_trip_outputs.immobility(reference="external", steps=1),
            "plot": day_trip_outputs.immobility(reference="external", steps=1, output="plot"),
        })
    plan = model_batch.explain()
    assert "plot" in plan["outputs"]["table"]["shared_with"]
    values = model_batch.compute()
    assert set(values["history"]["step"]) == {1, 2}
    assert values["history"]["p_immobility_reference"].null_count() == 0
    assert any(trace.name == "Reference" for trace in values["plot"].data)


def test_sparse_dimension_groups_count_missing_seed_as_zero(tmp_path, monkeypatch):
    """Check that a group missing in one seed still contributes a zero."""

    def run(
        day_type: str,
        *,
        scenario: str | None = None,
        sensitivity_case=None,
        replication: int = 0,
    ):
        if isinstance(scenario, Scenario):
            sensitivity_case, scenario = scenario.sensitivity_case, scenario.name
        demand_groups = pl.DataFrame(
            {
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "n_persons": [2.0, 1.0],
            }
        )
        mode = ["car", "walk"] if replication == 0 else ["car", "car"]
        plan_steps = pl.DataFrame(
            {
                "activity_seq_id": [1, 1],
                "home_zone_id": ["z1", "z2"],
                "csp": ["worker", "retired"],
                "from": ["z1", "z2"],
                "to": ["z3", "z4"],
                "mode": mode,
                "distance": [10.0, 5.0],
                "time": [1.0, 0.5],
                "n_persons": [2.0, 1.0],
            }
        )
        return _FakeRun(
            base_folder=tmp_path,
            name=f"{scenario}-{day_type}-{replication}",
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            costs=pl.DataFrame({"from": [], "to": [], "mode": []}),
            iteration_metrics=pl.DataFrame({"step": [1], "total_loss": [0.0]}),
        )

    results = _TestResultScope(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=2,
    )

    share = resolve_for_test(results.metrics.trip_count(by_variable="mode", normalize_by="metric_total", normalize_scope="study_area")).sort("mode")

    assert share["mode"].to_list() == ["car", "walk"]
    assert share["trip_count_share"].to_list() == pytest.approx([5.0 / 6.0, 1.0 / 6.0])


def test_activity_duration_distribution_and_time_series_are_model_only_by_default(tmp_path, monkeypatch):
    """Check time-distribution products can opt into survey rows."""
    results = _results(tmp_path)

    duration = resolve_for_test(results.metrics.activity_duration_distribution(bin_width_minutes=60))
    duration_with_external = resolve_for_test(results.metrics.activity_duration_distribution(
        reference="external",
        bin_width_minutes=60,
    ))
    time_series = resolve_for_test(results.metrics.activity_time_series(interval_minutes=60))
    time_series_with_external = resolve_for_test(results.metrics.activity_time_series(
        reference="external",
        interval_minutes=60,
    ))

    assert {"model"} == set(duration["source"].to_list())
    assert {"model", "survey"} == set(duration_with_external["source"].to_list())
    assert {"model"} == set(time_series["source"].to_list())
    assert {"model", "survey"} == set(time_series_with_external["source"].to_list())


def test_activity_diagnostics_filter_inner_residents_for_model_and_survey(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.population.transport_zones.frame.loc[1, "is_inner_zone"] = False
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {
            "duration": day_trip_outputs.activity_duration_distribution(
                reference="external", inner_zone_residents_only=True, bin_width_minutes=60),
            "time": day_trip_outputs.activity_time_series(
                reference="external", inner_zone_residents_only=True, interval_minutes=60),
            "early": day_trip_outputs.activity_duration_distribution(
                reference="external", steps=1, inner_zone_residents_only=True, bin_width_minutes=60),
        })
    values = model_batch.compute()
    assert values["duration"].group_by("source").agg(pl.col("weighted_visits").sum()).sort("source")["weighted_visits"].to_list() == [2.0, 2.0]
    assert values["early"].group_by("source").agg(pl.col("weighted_visits").sum()).sort("source")["weighted_visits"].to_list() == [2.0, 2.0]
    totals = values["time"].group_by("source", "time_bin_start").agg(pl.col("n_persons").sum())
    assert totals["n_persons"].to_list() == pytest.approx([2.0] * totals.height)


def test_terminal_home_filter_keeps_replications_independent():
    from mobility.trips.group_day_trips.results.assets.survey_time_diagnostics import _filter_terminal_home_steps

    steps = pl.DataFrame({
        "scenario": ["default"] * 4, "sensitivity_case": ["base"] * 4,
        "day_type": ["weekday"] * 4, "step": [1] * 4, "replication": [0, 0, 1, 1],
        "activity_seq_id": [1] * 4, "seq_step_index": [1, 2, 1, 3],
        "activity": ["work", "home", "work", "home"],
    }).lazy()
    filtered = _filter_terminal_home_steps(steps, set(steps.collect_schema().names())).collect()
    assert filtered["activity"].to_list() == ["work", "work"]


def test_activity_duration_distribution_and_time_series_can_plot(tmp_path, monkeypatch):
    """Check time-distribution products can return figures."""
    results = _results(tmp_path)

    duration_fig = resolve_for_test(results.metrics.activity_duration_distribution(
        bin_width_minutes=60,
        output="plot",
        width=640,
        height=360,
    ))
    time_series_fig = resolve_for_test(results.metrics.activity_time_series(
        interval_minutes=60,
        output="plot",
        width=640,
        height=360,
    ))
    panels = resolve_for_test(results.metrics.activity_time_series(
        reference="external", interval_minutes=60, output="plot", plot_mode="activity_panels",
    ))

    assert isinstance(duration_fig, BaseFigure)
    assert {trace.name for trace in panels.data} == {"Model", "Survey"}
    assert all(trace.type == "scatter" for trace in panels.data)
    assert duration_fig.layout.title.text == "Activity duration distribution"
    assert duration_fig.layout.width == 640
    assert isinstance(time_series_fig, BaseFigure)
    assert time_series_fig.layout.title.text == "Activity time series"
    assert time_series_fig.layout.width == 640
    assert all(trace.type == "bar" for trace in time_series_fig.data)
    assert time_series_fig.layout.barmode == "stack"


def test_activity_plot_exports_are_explicit_and_share_calculations(tmp_path, monkeypatch, plotly_svg_writer):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    monkeypatch.setattr(group_day_trips, "_build_pooled_run",
                        lambda setup, parameters, day_type, scenarios, replication:
                        SimpleNamespace(runs={scenarios[0].scenario_id: factory(day_type.value)}))
    duration_path = tmp_path / "duration.svg"
    time_path = tmp_path / "activity.svg"
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
    )
    model_batch = batch_for_model(model, {
            "duration": day_trip_outputs.activity_duration_distribution(),
            "duration_svg": day_trip_outputs.activity_duration_distribution(output="plot", destination=duration_path),
            "time": day_trip_outputs.activity_time_series(),
            "time_svg": day_trip_outputs.activity_time_series(output="plot", destination=time_path),
        })
    explanation = model_batch.explain()
    assert "duration_svg" in explanation["outputs"]["duration"]["shared_with"]
    assert "time_svg" in explanation["outputs"]["time"]["shared_with"]
    assert not duration_path.exists() and not time_path.exists()
    outputs = model_batch.compute()
    assert outputs["duration_svg"] == duration_path
    assert outputs["time_svg"] == time_path
    assert duration_path.read_text(encoding="utf-8").lstrip().startswith("<svg")
    assert time_path.read_text(encoding="utf-8").lstrip().startswith("<svg")
    assert len(plotly_svg_writer) == 2
    assert all(isinstance(figure, BaseFigure) and path.suffix == ".svg" for figure, path in plotly_svg_writer)


def test_configured_demand_group_and_opportunity_views_share_work(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    builds = []

    def build(setup, parameters, day_type, scenarios, replication):
        builds.append(replication)
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.population.transport_zones.frame.loc[1, "is_inner_zone"] = False
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    zone_calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")
    grid_calls = _record_metric_plot(monkeypatch, "plot_metric_grid_by_zone")
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
    )
    model_batch = batch_for_model(model, {
            "demand": day_trip_outputs.trip_count_by_demand_group(steps=1),
            "demand_plot": day_trip_outputs.trip_count_by_demand_group(steps=1, output="plot"),
            "occupation": day_trip_outputs.opportunity_occupation(steps=1),
            "occupation_plot": day_trip_outputs.opportunity_occupation(steps=1, output="plot"),
            "all_residents": day_trip_outputs.opportunity_occupation(steps=1, inner_zone_residents_only=False),
        })
    plan = model_batch.explain()
    assert "demand_plot" in plan["outputs"]["demand"]["shared_with"]
    assert "occupation_plot" in plan["outputs"]["occupation"]["shared_with"]
    assert {"demand_groups", "plan_steps", "opportunities"} <= set(plan["outputs"]["occupation"]["inputs"])
    values = model_batch.compute()
    assert values["demand"].sort("home_zone_id")["n_trips_per_person"].to_list() == [1.0, 1.0]
    assert values["occupation"].sort("activity")["opportunity_occupation"].to_list() == pytest.approx([0.0, 0.85])
    assert values["all_residents"].sort("activity")["opportunity_occupation"].to_list() == pytest.approx([0.075, 0.85])
    assert len(zone_calls) == len(grid_calls) == 1
    assert builds == [0]


def test_opportunity_occupation_returns_table(tmp_path, monkeypatch):
    """Check opportunity occupation keeps capacities with modeled duration."""
    results = _results(tmp_path)

    occupation = resolve_for_test(results.metrics.opportunity_occupation()).sort("activity")

    assert occupation["transport_zone_id"].to_list() == ["z4", "z3"]
    assert occupation["activity"].to_list() == ["shop", "work"]
    assert occupation["duration"].to_list() == pytest.approx([0.75, 17.0])
    assert occupation["opportunity_occupation"].to_list() == pytest.approx([0.075, 0.85])
    assert occupation["n_replications"].to_list() == [2, 2]


def test_opportunity_occupation_retains_unused_stock_and_masks_map(tmp_path, monkeypatch):
    results = _results(tmp_path)
    for context in results.run_contexts:
        run = context.run
        run.frames["opportunities"] = pl.concat([
            run.frames["opportunities"],
            pl.DataFrame({"to": ["z1"], "activity": ["work"], "opportunity_capacity": [50.0]}),
        ])
    values = resolve_for_test(results.metrics.opportunity_occupation(inner_zone_residents_only=False))
    unused = values.filter(pl.col("transport_zone_id") == "z1")
    assert unused["opportunity_capacity"].to_list() == [50.0]
    assert unused["duration"].to_list() == [0.0]
    assert unused["opportunity_occupation"].to_list() == [0.0]
    calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")
    resolve_for_test(results.metrics.opportunity_occupation(activity="work", output="plot", mask_outliers=True))
    assert calls[0]["args"][1].sort("transport_zone_id")["opportunity_occupation"].to_list() == [0.0, 0.0]


def test_zone_outlier_filter_uses_zero_for_zones_without_values():
    from mobility.trips.group_day_trips.results.metrics import _mask_zone_outliers

    zones = SimpleNamespace(_get=lambda: pd.DataFrame({"transport_zone_id": ["a", "b", "c", "d"]}))
    values = pl.DataFrame({"scenario": ["one", "one"], "zone": ["a", "b"], "value": [1.0, 100.0]})
    masked = _mask_zone_outliers(values, transport_zones=zones, zone_column="zone",
                                metric="value", groups=["scenario"]).sort("zone")
    assert masked["value"].to_list() == [1.0, None, 0.0, 0.0]


def test_opportunity_occupation_plot_uses_zone_helpers(tmp_path, monkeypatch):
    """Check opportunity occupation can be mapped by activity or as one activity."""
    results = _results(tmp_path)
    zone_calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")
    grid_calls = _record_metric_plot(monkeypatch, "plot_metric_grid_by_zone")

    grid_fig = resolve_for_test(results.metrics.opportunity_occupation(output="plot"))
    zone_fig = resolve_for_test(results.metrics.opportunity_occupation(activity="work", output="plot"))

    assert isinstance(grid_fig, BaseFigure)
    assert isinstance(zone_fig, BaseFigure)
    assert grid_calls[0]["kwargs"]["metric"] == "opportunity_occupation"
    assert grid_calls[0]["kwargs"]["variable_column"] == "activity"
    assert zone_calls[0]["args"][1]["activity"].unique().to_list() == ["work"]


def test_metric_output_plot_returns_report_figure(tmp_path, monkeypatch):
    """Check compact metric methods can return Plotly figures."""
    results = _results(tmp_path)

    fig = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
        output="plot",
        width=640,
        height=360,
    ))

    assert isinstance(fig, BaseFigure)
    assert fig.layout.width == 640
    assert fig.layout.height == 360
    assert fig.layout.title.text == "Gap to reference: Travel distance per person by mode"
    assert all(trace.type == "bar" for trace in fig.data)
    assert [trace.name for trace in fig.data] == ["default"]
    assert list(fig.data[0].x) == ["car", "walk"]
    assert list(fig.data[0].y) == pytest.approx([10.0 - 16.0 / 3.0, 2.0 - 4.0 / 3.0])


def test_metric_plots_include_all_scenarios_by_default(tmp_path, monkeypatch):
    """Check that plots use every scenario in the result set by default."""
    results = _results(tmp_path, scenarios=["default", "test"])

    fig = resolve_for_test(results.metrics.travel_distance(by_variable="mode", normalize_by="person_count", normalize_scope="study_area", output="plot"))

    assert [trace.name for trace in fig.data] == ["default", "test"]
    assert all(trace.type == "bar" for trace in fig.data)
    assert list(fig.data[0].y) == pytest.approx([10.0, 2.0])
    assert list(fig.data[1].y) == pytest.approx([12.0, 3.0])


@pytest.mark.parametrize("show_sensitivity", [False, True])
def test_plot_keeps_scenario_and_sensitivity_values_separate(tmp_path, show_sensitivity):
    """Every displayed case has its own labelled values in each scenario."""
    results = _titled_results(tmp_path)
    results.sensitivity_cases = [
        None,
        SensitivityCase(
            case_id="car_1", parameter_name="car.cost", parameter_label="Car cost",
            variation_type="relative", variation_value=-0.2, variation_label="−20%",
        ),
    ]
    values = pl.DataFrame({
        "scenario": ["default", "default", "test", "test"],
        "sensitivity_case": ["base", "car_1", "base", "car_1"],
        "mode": ["car"] * 4,
        "trip_count": [10.0, 11.0, 20.0, 22.0],
        "trip_count_std": [0.0] * 4,
        "step": [1] * 4,
    })
    fig = results.metrics._plot_metric_table(
        values, name="trip_count", by_zone=None, by_variable="mode",
        normalize_by=None, normalize_scope=None, reference=None,
        reference_view="gap", scenarios=None, show_sensitivity=show_sensitivity,
        width=760, height=460, labels=True, n_largest=None,
        min_value=None, min_share=None, max_line_width=8.0, min_line_width=0.1,
    )
    actual = {trace.name: list(trace.y) for trace in fig.data}
    if show_sensitivity:
        assert actual == {
            "Reference · base": [10.0], "Reference · Car cost −20%": [11.0],
            "Project test · base": [20.0], "Project test · Car cost −20%": [22.0],
        }
    else:
        assert actual == {"Reference": [10.0], "Project test": [20.0]}


def test_sensitivity_plot_and_table_share_a_result_batch(tmp_path):
    """Hiding plot cases does not remove them from the metric table."""
    case = SensitivityCase(
        case_id="car_1", parameter_name="car.cost", parameter_label="Car cost",
        variation_type="relative", variation_value=-0.2, variation_label="−20%",
    )
    results = _TestResultScope(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default", "test"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    values = results.get_all(
        table=results.metrics.trip_count(by_variable="mode"),
        base_plot=results.metrics.trip_count(by_variable="mode", output="plot"),
        all_plot=results.metrics.trip_count(
            by_variable="mode", output="plot", show_sensitivity=True,
        ),
    )
    assert set(values["table"]["sensitivity_case"].to_list()) == {"base", "car_1"}
    assert len(values["base_plot"].data) == 2
    assert {trace.name for trace in values["all_plot"].data} == {
        "default · base", "default · Car cost −20%",
        "test · base", "test · Car cost −20%",
    }


def test_survey_reference_metric_covers_each_sensitivity_case(tmp_path):
    case = SensitivityCase(
        case_id="car_1", parameter_name="car.cost", variation_type="relative",
        variation_value=-0.2, variation_label="−20%",
    )
    results = _TestResultScope(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default", "test"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    values = resolve_for_test(results.metrics.trip_count(by_variable="mode", reference="external"))
    assert values.select("scenario", "sensitivity_case").unique().height == 4
    assert values["trip_count_reference"].null_count() == 0
    plot = resolve_for_test(results.metrics.trip_count(
        by_variable="mode", reference="external", output="plot", show_sensitivity=True,
    ))
    assert len(plot.data) == 4


@pytest.mark.parametrize("method", ["activity_duration_distribution", "activity_time_series"])
def test_activity_survey_reference_covers_each_sensitivity_case(tmp_path, method):
    case = SensitivityCase(
        case_id="car_1", parameter_name="car.cost", variation_type="relative",
        variation_value=-0.2, variation_label="−20%",
    )
    results = _TestResultScope(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default", "test"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    values = resolve_for_test(getattr(results.metrics, method)(reference="external"))
    scope = values.select("scenario", "sensitivity_case", "source").unique()
    assert scope.height == 8
    assert set(scope["sensitivity_case"]) == {"base", "car_1"}
    assert set(scope["source"]) == {"model", "survey"}


@pytest.mark.parametrize(
    ("method", "helper", "frame_argument"),
    [
        ("activity_duration_distribution", "plot_activity_duration_distribution", 0),
        ("activity_time_series", "plot_activity_time_series", 0),
        ("opportunity_occupation", "plot_metric_grid_by_zone", 1),
    ],
)
def test_specialized_plots_keep_sensitivity_cases(tmp_path, monkeypatch, method, helper, frame_argument):
    case = SensitivityCase(
        case_id="car_1", parameter_name="car.cost", variation_type="relative",
        variation_value=-0.2, variation_label="−20%",
    )
    results = _TestResultScope(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default", "test"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    calls = _record_metric_plot(monkeypatch, helper)
    resolve_for_test(getattr(results.metrics, method)(output="plot", show_sensitivity=True))
    frame = calls[0]["args"][frame_argument]
    assert frame.select("scenario", "sensitivity_case").unique().height == 4
    assert len(calls[0]["kwargs"]["scenario_titles"]) == 4


def test_metric_plot_uses_line_chart_for_multiple_iterations(tmp_path, monkeypatch):
    """Check metric plots use iteration lines when several iterations are selected."""
    results = _results(tmp_path)

    fig = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        steps=[1, 2],
        output="plot",
        width=640,
        height=360,
    ))

    assert isinstance(fig, BaseFigure)
    assert fig.layout.title.text == "Travel distance by mode"
    assert fig.layout.title.y == pytest.approx(0.98)
    assert fig.layout.legend.y == pytest.approx(1.03)
    assert 85 <= fig.layout.margin.t <= 100
    assert fig.layout.xaxis.title.text == "Simulation step"
    assert all(trace.type == "scatter" for trace in fig.data)
    ribbon_traces = [trace for trace in fig.data if trace.fill == "toself"]
    line_traces = [trace for trace in fig.data if trace.mode == "lines+markers"]
    assert len(ribbon_traces) == 2
    assert all(not trace.showlegend for trace in ribbon_traces)
    assert [trace.name for trace in line_traces] == ["car", "walk"]
    assert all(trace.error_y.to_plotly_json() == {} for trace in line_traces)
    assert list(line_traces[0].x) == [1, 2]
    assert list(line_traces[0].y) == pytest.approx([15.0, 30.0])
    assert list(line_traces[1].x) == [1, 2]
    assert list(line_traces[1].y) == pytest.approx([3.0, 6.0])


def test_metric_plot_uses_gap_for_scenario_reference(tmp_path, monkeypatch):
    """Check scenario-reference plots show the gap to the reference scenario."""
    results = _results(tmp_path, scenarios=["default", "test"])

    fig = resolve_for_test(results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
        output="plot",
    ))

    assert isinstance(fig, BaseFigure)
    assert fig.layout.title.text == "Gap to reference: Travel distance by mode"
    assert all(trace.type == "bar" for trace in fig.data)
    assert [trace.name for trace in fig.data] == ["test"]
    assert list(fig.data[0].x) == ["car", "walk"]
    assert list(fig.data[0].y) == pytest.approx([6.0, 3.0])


def test_metric_plots_use_scenario_titles_when_available(tmp_path, monkeypatch):
    """Check plot legends show scenario titles while tables keep scenario names."""
    results = _titled_results(tmp_path)

    table = resolve_for_test(results.metrics.travel_distance(by_variable="mode"))
    fig = resolve_for_test(results.metrics.travel_distance(by_variable="mode", output="plot"))

    assert table["scenario"].unique(maintain_order=True).to_list() == ["default", "test"]
    assert [trace.name for trace in fig.data] == ["Reference", "Project test"]


def test_metric_plots_can_filter_scenarios(tmp_path, monkeypatch):
    """Check that plot methods can select one scenario from the result set."""
    results = _results(tmp_path, scenarios=["default", "test"])

    fig = resolve_for_test(results.metrics.trip_count(
        by_variable="mode",
        normalize_by="metric_total", normalize_scope="study_area",
        output="plot",
        scenarios="test",
    ))

    assert [trace.name for trace in fig.data] == ["test"]


def test_home_zone_metric_plot_uses_map_helper(tmp_path, monkeypatch):
    """Check home-zone metric plots are maps over loaded scenarios."""
    results = _results(tmp_path, scenarios=["default", "test"])
    calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")

    fig = resolve_for_test(results.metrics.travel_distance(
        by_zone="home_zone",
        normalize_by="person_count", normalize_scope="zone",
        output="plot",
        width=640,
        height=360,
    ))
    resolve_for_test(results.metrics.travel_distance(
        by_zone="home_zone",
        normalize_by="person_count", normalize_scope="zone",
        output="plot",
    ))

    assert isinstance(fig, BaseFigure)
    assert len(calls) == 2
    assert calls[0]["args"][0] is calls[1]["args"][0]
    assert calls[0]["kwargs"]["metric"] == "travel_distance_per_person"
    assert calls[0]["kwargs"]["zone_column"] == "home_zone_id"
    assert calls[0]["kwargs"]["title"] == "Travel distance per person by home zone"
    assert calls[0]["kwargs"]["width"] == 640
    assert calls[0]["kwargs"]["height"] == 360
    assert calls[0]["args"][1]["scenario"].unique(maintain_order=True).to_list() == ["default", "test"]
    assert "home_zone_id" in calls[0]["args"][1].columns


def test_zone_variable_metric_plot_uses_grid_map_helper(tmp_path, monkeypatch):
    """Check zone-variable metric plots are scenario x variable map grids."""
    results = _results(tmp_path, scenarios=["default", "test"])
    calls = _record_metric_plot(monkeypatch, "plot_metric_grid_by_zone")

    fig = resolve_for_test(results.metrics.trip_count(
        by_zone="home_zone",
        by_variable="mode",
        normalize_by="metric_total",
        normalize_scope="zone",
        output="plot",
        width=640,
        height=360,
    ))

    assert isinstance(fig, BaseFigure)
    assert calls[0]["kwargs"]["metric"] == "trip_count_share"
    assert calls[0]["kwargs"]["zone_column"] == "home_zone_id"
    assert calls[0]["kwargs"]["variable_column"] == "mode"
    assert calls[0]["kwargs"]["title"] == "Trip count share by home zone and mode"
    assert calls[0]["kwargs"]["width"] == 640
    assert calls[0]["kwargs"]["height"] == 360


def test_reference_gap_map_uses_diverging_colors(tmp_path, monkeypatch):
    """Check map plots of reference gaps use a zero-centered diverging scale."""
    results = _results(tmp_path, scenarios=["default", "test"])
    calls = _record_metric_plot(monkeypatch, "plot_metric_grid_by_zone")
    zone_calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")

    fig = resolve_for_test(results.metrics.trip_count(
        by_variable="mode",
        by_zone="home_zone",
        normalize_by="metric_total",
        normalize_scope="zone",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference=("scenario", "default"),
    ))

    assert isinstance(fig, BaseFigure)
    assert calls[0]["kwargs"]["metric"] == "gap"
    assert calls[0]["kwargs"]["title"] == "Gap to reference: Trip count share by home zone and mode"
    assert calls[0]["kwargs"]["diverging_center"] == 0.0
    assert calls[0]["args"][1]["scenario"].unique(maintain_order=True).to_list() == ["test"]

    emissions_fig = resolve_for_test(results.metrics.ghg_emissions(
        by_zone="home_zone",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference=("scenario", "default"),
    ))

    assert isinstance(emissions_fig, BaseFigure)
    assert zone_calls[0]["kwargs"]["metric"] == "gap"
    assert zone_calls[0]["kwargs"]["zone_column"] == "home_zone_id"
    assert zone_calls[0]["kwargs"]["title"] == "Gap to reference: Ghg emissions by home zone"
    assert zone_calls[0]["kwargs"]["diverging_center"] == 0.0
    assert zone_calls[0]["args"][1]["home_zone_id"].to_list() == ["z1", "z2"]
    assert zone_calls[0]["args"][1]["gap"].to_list() == pytest.approx([0.0, 0.0])


def test_configured_od_flows_filter_modes_and_share_the_map_calculation(tmp_path, monkeypatch, plotly_svg_writer):
    from mobility.trips.group_day_trips.results import od_flows

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    calls = []

    def build(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        steps = run._iteration_plan_steps[1]
        first, second = steps.head(1), steps.tail(1)
        run._iteration_plan_steps[1] = pl.concat([
            first.with_columns(pl.lit("walk/public_transport/walk").alias("mode")),
            first.with_columns(pl.lit("bicycle/public_transport/walk").alias("mode")),
            second.with_columns(pl.lit("walk/public_transport/walk").alias("mode"),
                                pl.col("from").alias("to")),
        ])
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    def plot(maps, values, **kwargs):
        calls.append((values, kwargs))
        return go.Figure()

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    monkeypatch.setattr(od_flows, "plot_metric_flows_by_zone", plot)
    common = dict(mode="public_transport", steps=1, n_largest=1)
    label_data = gpd.GeoDataFrame({"local_admin_unit_name": ["City"], "prominence": [1]},
                                 geometry=gpd.points_from_xy([2.0], [48.0]), crs="EPSG:4326")
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
    )
    model_batch = batch_for_model(model, {
            "flows": day_trip_outputs.od_flows(**common),
            "plot": day_trip_outputs.od_flows(**common, output="plot", color="red", opacity=0.4,
                                               label_data=label_data, label_sizes=(12, 8, 5), label_color="green"),
            "export": day_trip_outputs.od_flows(**common, output="plot", destination=tmp_path / "flows.svg"),
            "mode_counts": day_trip_outputs.od_flows(mode="count", steps=1),
        })
    assert "plot" in model_batch.explain()["outputs"]["flows"]["shared_with"]
    assert not (tmp_path / "flows.svg").exists()
    result = model_batch.compute()
    assert result["flows"].select("origin_zone_id", "destination_zone_id", "trip_count").rows() == [("z1", "z3", 4.0)]
    assert dict(result["mode_counts"].select("mode", "count").rows()) == {
        "walk/public_transport/walk": 2.0, "bicycle/public_transport/walk": 1.0,
    }
    assert calls[0][1]["flow_color"] == "red"
    assert calls[0][1]["flow_opacity"] == 0.4
    assert calls[0][1]["label_data"] is label_data
    assert calls[0][1]["label_sizes"] == (12, 8, 5)
    assert calls[0][1]["label_color"] == "green"
    assert result["export"].read_text(encoding="utf-8").lstrip().startswith("<svg")
    assert len(plotly_svg_writer) == 1 and isinstance(plotly_svg_writer[0][0], BaseFigure)


def test_od_flow_mode_counts_include_empty_replications(tmp_path):
    results = _results(tmp_path, n_replications=2)
    for context in results.run_contexts:
        if context.replication == 1:
            context.run._iteration_plan_steps[1] = context.run._iteration_plan_steps[1].with_columns(
                pl.lit(0).alias("activity_seq_id"), pl.lit("stay_home").alias("mode")
            )
    values = resolve_for_test(results.metrics.od_flows(mode="count", steps=1)).sort("mode")
    assert values["mode"].to_list() == ["car", "stay_home", "walk"]
    assert values["count"].to_list() == [0.5, 1.0, 0.5]
    assert values["n_replications"].to_list() == [2, 2, 2]


def test_origin_destination_metric_plot_uses_flow_map_helper(tmp_path, monkeypatch):
    """Check OD metric plots use the flow-map helper with default top-N filtering."""
    results = _results(tmp_path, scenarios=["default", "test"])
    calls = _record_metric_plot(monkeypatch, "plot_metric_flows_by_zone")

    fig = resolve_for_test(results.metrics.ghg_emissions(
        by_zone=["origin_zone", "destination_zone"],
        output="plot",
        width=640,
        height=360,
        n_largest=50,
        min_value=1.0,
    ))

    assert isinstance(fig, BaseFigure)
    assert calls[0]["kwargs"]["metric"] == "ghg_emissions"
    assert calls[0]["kwargs"]["origin_column"] == "origin_zone_id"
    assert calls[0]["kwargs"]["destination_column"] == "destination_zone_id"
    assert calls[0]["kwargs"]["title"] == "Ghg emissions by origin zone and destination zone"
    assert calls[0]["kwargs"]["width"] == 640
    assert calls[0]["kwargs"]["height"] == 360
    assert calls[0]["kwargs"]["scenario_titles"] == {}
    assert calls[0]["kwargs"]["n_largest"] == 50
    assert calls[0]["kwargs"]["min_value"] == 1.0
    assert calls[0]["kwargs"]["min_share"] is None
    assert calls[0]["kwargs"]["max_line_width"] == 8.0
    assert calls[0]["kwargs"]["min_line_width"] == 0.1


def test_home_zone_metric_map_facets_scenarios():
    """Check the home-zone map helper creates one map facet per scenario."""
    zones = gpd.GeoDataFrame(
        {
            "transport_zone_id": ["z1", "z2"],
            "is_inner_zone": [True, True],
            "geometry": [
                Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]),
                Polygon([(1, 0), (2, 0), (2, 1), (1, 1)]),
            ],
        },
        crs=4326,
    )
    maps = TransportZoneMaps(zones)
    values = pl.DataFrame(
        {
            "scenario": ["default", "default", "test", "test"],
            "day_type": ["weekday", "weekday", "weekday", "weekday"],
            "home_zone_id": ["z1", "z2", "z1", "z2"],
            "travel_distance_per_person": [1.0, 2.0, 3.0, 4.0],
            "travel_distance_per_person_std": [0.1, 0.2, 0.3, 0.4],
            "n_replications": [2, 2, 2, 2],
        }
    )

    fig = plot_metric_by_zone(
        maps,
        values,
        metric="travel_distance_per_person",
        zone_column="home_zone_id",
        title="Travel distance per person by home zone",
        scenario_titles={"default": "Reference", "test": "Project test"},
        width=500,
        height=300,
    )

    assert isinstance(fig, BaseFigure)
    assert fig.layout.width == 1240
    assert fig.layout.height == 620
    assert len(fig.data) == 2
    assert [annotation.text for annotation in fig.layout.annotations] == ["Reference", "Project test"]


def test_zone_variable_metric_map_uses_variable_rows_and_scenario_columns():
    """Check the zone-variable map helper puts variables in rows."""
    seen = {}

    class FakeMaps:
        """Small map facade that records the requested grid layout."""

        def metric_grid(self, values, **kwargs):
            """Record the grid call and return a figure."""
            seen["values"] = values
            seen["kwargs"] = kwargs
            return go.Figure()

    values = pl.DataFrame(
        {
            "scenario": ["default", "test", "default", "test"],
            "home_zone_id": ["z1", "z1", "z2", "z2"],
            "mode": ["car", "car", "walk", "walk"],
            "trip_count_share": [0.7, 0.6, 0.3, 0.4],
            "trip_count_share_std": [0.01, 0.02, 0.03, 0.04],
        }
    )

    fig = plot_metric_grid_by_zone(
        FakeMaps(),
        values,
        metric="trip_count_share",
        zone_column="home_zone_id",
        variable_column="mode",
        title="Trip count share by home zone and mode",
        width=640,
        height=360,
    )

    assert isinstance(fig, BaseFigure)
    assert seen["kwargs"]["row_column"] == "mode"
    assert seen["kwargs"]["column_column"] == "scenario"
    assert seen["kwargs"]["value_column"] == "trip_count_share"
    assert seen["kwargs"]["hover_columns"] == ["trip_count_share_std"]
    assert seen["kwargs"]["range_color"] == (0.0, 1.0)
    assert seen["values"]["transport_zone_id"].to_list() == ["z1", "z1", "z2", "z2"]


def test_reference_gap_metric_map_uses_zero_centered_diverging_scale():
    """Check gap map helpers use blue-white-red colors centered on zero."""
    seen = {}

    class FakeMaps:
        """Small map facade that records the requested color settings."""

        def metric_grid(self, values, **kwargs):
            """Record the grid call and return a figure."""
            seen["kwargs"] = kwargs
            return go.Figure()

    values = pl.DataFrame(
        {
            "scenario": ["test", "test"],
            "home_zone_id": ["z1", "z2"],
            "mode": ["car", "walk"],
            "gap": [-0.25, 0.5],
            "gap_std": [0.01, 0.02],
        }
    )

    fig = plot_metric_grid_by_zone(
        FakeMaps(),
        values,
        metric="gap",
        zone_column="home_zone_id",
        variable_column="mode",
        title="Gap to reference: trip count share",
        diverging_center=0.0,
    )

    assert isinstance(fig, BaseFigure)
    assert seen["kwargs"]["color_continuous_midpoint"] == 0.0
    assert seen["kwargs"]["color_continuous_scale"] == [
        [0.0, "#2166AC"],
        [0.5, "#FFFFFF"],
        [1.0, "#B2182B"],
    ]
    assert seen["kwargs"]["range_color"] == (-0.5, 0.5)


def test_results_do_not_expose_parallel_analysis_namespaces(tmp_path, monkeypatch):
    """The configured model and its runs expose no retired analysis namespaces."""
    from mobility.trips.group_day_trips.core.run import Run

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    assert all(not hasattr(model, name) for name in ("plots", "diagnostics", "results"))
    assert all(not hasattr(Run, name) for name in ("results", "diagnostics", "transitions"))


def test_metric_arguments_are_validated(tmp_path, monkeypatch):
    """Check bad query arguments fail with clear errors."""
    results = _results(tmp_path)

    with pytest.raises(ValueError, match="table"):
        results.metrics.trip_count(by_variable="mode", output="figure")

    with pytest.raises(ValueError, match="normalize_by"):
        results.metrics.trip_count(normalize_by="share")

    with pytest.raises(ValueError, match="by_variable"):
        results.metrics.trip_count(by_variable="bad")

    with pytest.raises(ValueError, match="metric_total"):
        results.metrics.trip_count(normalize_by="metric_total", normalize_scope="study_area")

    with pytest.raises(ValueError, match="normalize_scope"):
        results.metrics.trip_count(by_variable="mode", normalize_by="person_count")

    with pytest.raises(TypeError, match="unexpected keyword"):
        results.metrics.trip_count(by="mode")

    with pytest.raises(ValueError, match="No reference"):
        results.metrics.cost(by_variable="mode", reference="external")

    with pytest.raises(ValueError, match="reference should"):
        results.metrics.trip_count(by_variable="mode", reference="survey")

    with pytest.raises(ValueError, match="Missing scenarios"):
        resolve_for_test(results.metrics.trip_count(by_variable="mode", output="plot", scenarios="other"))


def test_single_replication_keeps_multi_seed_schema(tmp_path, monkeypatch):
    """Check that one seed still returns the multi-seed schema."""
    results = _results(tmp_path, replication=0)

    metric = resolve_for_test(results.metrics.travel_distance(normalize_by="person_count", normalize_scope="study_area"))

    assert metric["travel_distance_per_person"].to_list() == pytest.approx([25.0 / 3.0])
    assert metric["travel_distance_per_person_std"].to_list() == [None]
    assert metric["n_replications"].to_list() == [1]


def test_results_rejects_invalid_replication(tmp_path, monkeypatch):
    """Check that invalid seed indices fail before any run is built."""

    with pytest.raises(ValueError, match="n_replications=2"):
        _TestResultScope(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios="default",
            n_replications=2,
            replications=[2],
        )


def test_survey_scope_uses_only_selected_scenario_case_pairs():
    from mobility.trips.group_day_trips.results.assets.survey_time_diagnostics import _with_result_scope

    scope = _with_result_scope(
        pl.DataFrame({"value": [1]}).lazy(),
        scenario_cases=[("default", "base"), ("project", "high")],
        day_type="weekday", iterations=[1], replications=[0],
    ).collect()
    assert set(scope.select("scenario", "sensitivity_case").iter_rows()) == {
        ("default", "base"), ("project", "high"),
    }


def test_result_scope_derives_metadata_from_selected_members_in_display_order(tmp_path):
    case = SensitivityValue.relative(1.0, [0.2], name="cost").cases()[0]
    selected = [Scenario(name="project", title="Project")._for_case(case, 7),
                Scenario(name="default", title="Reference")._for_case(None, 2)]
    results = _Results(run=_run_factory(tmp_path), day_type="weekday", n_replications=1,
                       expanded_scenarios=selected)
    assert results.scenarios == ["project", "default"]
    assert results.scenario_titles == {"project": "Project", "default": "Reference"}
    assert [context.scenario_context.scenario_id for context in results.run_contexts] == [7, 2]
    assert [(context.scenario, context.sensitivity_case_id) for context in results.run_contexts] == [
        ("project", "cost_1"), ("default", "base"),
    ]


def test_configured_waterfall_views_share_calculation_and_require_event_capture(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsOutputParameters, GroupDayTripsRunParameters
    from mobility.trips.group_day_trips.transitions import transition_metrics

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    calculations = []
    actual_tables = []
    create_table = _FakeRunTable.create_and_get_asset

    def record_table(table):
        actual_tables.append(table.table_name)
        return create_table(table)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            run.parameters.run.n_steps = 1
            run.frames["transitions"] = pl.DataFrame({"step": [1], "demand_group_id": [1]})
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    def calculate(transitions, groups, zones, quantity, top_n, demand_group_ids):
        calculations.append(transitions.collect().height)
        totals = pl.DataFrame({"step": [0, 1], "quantity_total": [3.0, 4.0],
                               "quantity_per_person": [1.5, 2.0]})
        pairs = pl.DataFrame({"step": [1], "state_pair": ["a → b"], "delta_quantity_per_person": [0.5]})
        return totals, pairs, {}

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", record_table)
    monkeypatch.setattr(transition_metrics, "_calculate_state_waterfall", calculate)
    monkeypatch.setattr(transition_metrics, "_build_state_waterfall_plot", lambda *args, **kwargs: "figure")
    declarations = {
        "summary": day_trip_outputs.transition_waterfall(quantity="utility"),
        "detail": day_trip_outputs.transition_waterfall(quantity="utility", view="detail"),
        "plot": day_trip_outputs.transition_waterfall(quantity="utility", view="plot"),
    }
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_steps=1),
                                           outputs=GroupDayTripsOutputParameters(cache_step_events=True)),
    )
    model_batch = batch_for_model(model, declarations)
    plan = model_batch.explain()
    assert plan["outputs"]["summary"]["event_capture"] == {"required": True, "enabled": True}
    assert plan["outputs"]["summary"]["type"] == "table"
    assert plan["outputs"]["summary"]["query"]["history_semantics_version"] == 2
    assert plan["outputs"]["plot"]["type"] == "plot"
    assert set(plan["outputs"]["summary"]["shared_with"]) == {"detail", "plot"}
    assert set(plan["outputs"]["summary"]["inputs"]) == {"transitions", "demand_groups"}
    assert actual_tables == []
    values = model_batch.compute()
    assert values["summary"]["utility_per_person"].to_list() == [1.5, 2.0]
    assert values["detail"]["step"].to_list() == [0, 1]
    assert values["detail"]["delta_utility_per_person"].to_list() == [1.5, 0.5]
    assert values["plot"] == "figure"
    assert calculations == [1]
    assert set(actual_tables) == set(plan["outputs"]["summary"]["inputs"])

    disabled = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
    )
    disabled_batch = batch_for_model(disabled, declarations)
    assert disabled_batch.explain()["outputs"]["summary"]["event_capture"]["enabled"] is False
    with pytest.raises(ValueError, match="cache_step_events=True"):
        disabled_batch.compute()


def test_waterfall_rejects_missing_intermediate_event_history(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsOutputParameters, GroupDayTripsRunParameters

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.parameters.run.n_steps = 3
        run.frames["transitions"] = pl.DataFrame({"step": [1, 3], "demand_group_id": [1, 1]})
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_steps=3),
                                           outputs=GroupDayTripsOutputParameters(cache_step_events=True)),

    )
    model_batch = batch_for_model(model, {"waterfall": day_trip_outputs.transition_waterfall(steps=[3])})
    with pytest.raises(ValueError, match=r"steps \[2\].*regenerate"):
        model_batch.compute()


def test_waterfall_late_step_keeps_initial_utility_baseline(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsOutputParameters
    from mobility.trips.group_day_trips.transitions.transition_schema import TRANSITION_EVENT_SCHEMA

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.parameters.run.n_steps = 2
        run.frames["demand_groups"] = run.frames["demand_groups"].with_columns(
            pl.col("home_zone_id").replace_strict({"z1": "1", "z2": "2"})
        )
        run.population.transport_zones.frame["transport_zone_id"] = ["1", "2"]
        event = {
            "step": 1, "demand_group_id": 1,
            "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1,
            "activity_seq_id_trans": 2, "time_seq_id_trans": 2, "dest_seq_id_trans": 2,
            "mode_seq_id_trans": 2, "n_persons_moved": 2.0,
            "utility_prev_from": 1.0, "utility_prev_to": 2.0,
            "utility_from": 1.5, "utility_to": 2.5,
            "tau_transition": 0.0, "q_transition": 1.0, "adjustment_factor": 1.0,
            "is_self_transition": False, "trip_count_from": 1.0, "trip_count_to": 1.0,
            "activity_time_from": 10.0, "activity_time_to": 9.5,
            "travel_time_from": 1.0, "travel_time_to": 1.2,
            "distance_from": 5.0, "distance_to": 7.0,
            "steps_from": "from", "steps_to": "to",
        }
        second = {**event, "step": 2, "utility_from": 2.5, "utility_to": 3.5,
                  "mode_seq_id_trans": 0, "distance_to": 0.0}
        run.frames["transitions"] = pl.DataFrame([event, second], schema=TRANSITION_EVENT_SCHEMA)
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=GroupDayTripsParameters(outputs=GroupDayTripsOutputParameters(cache_step_events=True)),

    )
    model_batch = batch_for_model(model, {
            "summary": day_trip_outputs.transition_waterfall(quantity="utility", steps=[2]),
            "plot": day_trip_outputs.transition_waterfall(quantity="utility", steps=[2], view="plot"),
            "distance": day_trip_outputs.transition_waterfall(quantity="distance", steps="all"),
        })
    values = model_batch.compute()
    summary = values["summary"]
    assert summary["step"].to_list() == [0, 2]
    assert summary["utility_total"].to_list() == [3.0, 7.0]
    assert values["distance"]["step"].to_list() == [0, 1, 2]
    assert values["distance"]["distance_total"].to_list() == [0.0, 14.0, 0.0]
    trace = values["plot"].data[0]
    assert list(trace.y)[:2] == ["iter 0 total", "iter 1 total"]
    assert list(trace.measure)[:2] == ["absolute", "absolute"]


def test_combined_travel_indicators_with_missing_modes(tmp_path, monkeypatch, plotly_svg_writer):

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    run = factory("weekday", scenario="default")
    run._reference_plan_steps.frame = run._reference_plan_steps.frame.with_columns(
        (pl.col("n_persons") * 2).alias("n_persons"),
        pl.when(pl.col("mode") == "walk").then(pl.lit("bicycle"))
        .otherwise(pl.col("mode")).alias("mode"),
    )

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"grouped": day_trip_outputs.travel_indicators(by_variable="mode"),
                 "country": day_trip_outputs.travel_indicators(),
                 "bins": day_trip_outputs.travel_indicators(by_variable="time_bin"),
                 "activity_time": day_trip_outputs.activity_time_series(reference="external", interval_minutes=60),
                 "plot": day_trip_outputs.travel_indicators(by_variable="mode", output="plot"),
                 "export": day_trip_outputs.travel_indicators(by_variable="mode", output="plot",
                                                             destination=tmp_path / "indicators.svg")})
    assert "plot" in model_batch.explain()["outputs"]["grouped"]["shared_with"]
    output = model_batch.compute()
    grouped = output["grouped"].select(["variable", "mode", "value", "value_ref", "delta", "delta_relative"])
    country = output["country"].select(["country", "variable", "value", "value_ref", "delta", "delta_relative"])
    grouped = grouped.sort(["variable", "mode"])
    assert grouped["value"].to_list() == pytest.approx([None, 20/3, 5/3, None, 2/3, 1/3, None, 2/3, 1/6])
    assert grouped["value_ref"].to_list() == pytest.approx([8/3, 32/3, None, 2/3, 4/3, None, 2/3, 4/3, None])
    assert grouped["delta"].to_list() == pytest.approx([None, -4.0, None, None, -2/3, None, None, -2/3, None])
    country = country.sort(["country", "variable"])
    assert country["value"].to_list() == pytest.approx([25/3, 1.0, 5/6])
    assert country["value_ref"].to_list() == pytest.approx([40/3, 2.0, 2.0])
    assert country["delta"].to_list() == pytest.approx([-5.0, -1.0, -7/6])
    bins = output["bins"].select(["variable", "time_bin", "value", "value_ref", "delta", "delta_relative"])
    bins = bins.sort(["variable", "time_bin"])
    assert bins["time_bin"].to_list() == ["[30, 45)", "[60, 1000000)"] * 3
    assert bins["value"].to_list() == pytest.approx([5/3, 20/3, 1/3, 2/3, 1/6, 2/3])
    assert bins["value_ref"].to_list() == pytest.approx([None, 40/3, None, 2.0, None, 2.0])
    assert {trace.name for trace in output["plot"].data} == {"Survey", "Model"}
    at_eight = output["activity_time"].filter(pl.col("time_label") == "08:00")
    occupancy = {(row["source"], row["label"]): row["n_persons"] for row in at_eight.to_dicts()}
    assert occupancy == pytest.approx({("model", "home"): 1.0, ("model", "in_transit:car"): 1.0,
                                      ("model", "work"): 1.0, ("survey", "home"): -1.0,
                                      ("survey", "in_transit:car"): 2.0, ("survey", "work"): 2.0})
    assert {annotation.text for annotation in output["plot"].layout.annotations} == {"Trips", "Travel time", "Distance"}
    assert output["plot"].layout.yaxis.matches is None
    assert output["export"].read_text(encoding="utf-8").lstrip().startswith("<svg")
    assert len(plotly_svg_writer) == 1 and isinstance(plotly_svg_writer[0][0], BaseFigure)


def test_combined_indicators_include_replications_missing_a_mode(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsRunParameters

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        if replication == 1:
            run.frames["plan_steps"] = run.frames["plan_steps"].with_columns(pl.lit("car").alias("mode"))
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=2, seeds=[0, 1])),

    )
    model_batch = batch_for_model(model, {"indicators": day_trip_outputs.travel_indicators(by_variable="mode")})
    walk = model_batch.compute()["indicators"].filter((pl.col("mode") == "walk") & (pl.col("variable") == "n_trips"))
    assert walk["value"].to_list() == pytest.approx([1 / 6])
    assert walk["value_ref"].to_list() == pytest.approx([1 / 3])
    assert walk["n_replications"].to_list() == [2]


@pytest.mark.parametrize("epsilon", [float("nan"), float("inf"), -1.0, 0.0, True])
def test_diagnostic_rejects_invalid_epsilon_during_planning(monkeypatch, epsilon):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    model_batch = batch_for_model(model, {"loss": day_trip_outputs.calibration_loss(epsilon=epsilon)})
    with pytest.raises(ValueError, match="positive finite"):
        model_batch.explain()


@pytest.mark.parametrize("groups", [["country"], ["mode", "mode"], "mode"])
def test_diagnostic_rejects_invalid_group_columns_during_planning(monkeypatch, groups):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"loss": day_trip_outputs.calibration_loss(view="comparison", group_columns=groups)})
    with pytest.raises((TypeError, ValueError), match="group_columns"):
        model_batch.explain()


def test_configured_diagnostic_histories_return_recorded_values(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.parameters.run.n_steps = 2
        run.frames["iteration_metrics"] = pl.DataFrame({
            "step": [1, 2], "total_loss": [4.0, 7.0], "trip_count_loss": [3.0, 5.0],
            "activity_loss": [0.1, 0.2], "distance_bin_loss": [0.2, 0.3],
            "time_bin_loss": [0.3, 0.4], "mode_loss": [0.4, 0.5],
            "observed_entropy": [0.7, 0.8],
        })
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {
            "loss": day_trip_outputs.calibration_loss(view="history", steps="all"),
            "entropy": day_trip_outputs.trip_pattern_entropy(view="history", steps=[2]),
            "trips": day_trip_outputs.trip_count_distribution(view="history", steps="all"),
            "recorded_steps": day_trip_outputs.step_metrics(steps=[2]),
        })
    values = model_batch.compute()
    assert values["loss"]["total_loss"].to_list() == [4.0, 7.0]
    assert values["loss"]["trip_count_loss"].to_list() == [3.0, 5.0]
    assert values["entropy"]["observed_entropy"].to_list() == [0.8]
    assert values["trips"]["trip_count_loss"].to_list() == [3.0, 5.0]
    assert values["loss"]["scenario"].to_list() == ["default", "default"]
    recorded_steps = values["recorded_steps"].collect()
    assert recorded_steps["step"].to_list() == [2]
    assert recorded_steps["total_loss"].to_list() == values["loss"].filter(pl.col("step") == 2)["total_loss"].to_list()
    assert {"scenario", "sensitivity_case", "day_type", "replication", "step"} <= set(recorded_steps.columns)
    values["recorded_steps"].close()

    invalid = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    invalid_batch = batch_for_model(invalid, {"history": day_trip_outputs.calibration_loss(view="history", epsilon=1e-5)})
    with pytest.raises(ValueError, match="history does not accept epsilon"):
        invalid_batch.explain()


@pytest.mark.parametrize("different_observations", [False, True])
def test_configured_diagnostics_recompute_from_selected_plan_steps(tmp_path, monkeypatch, different_observations):
    from mobility.trips.group_day_trips.evaluation.calibration_plan_steps import to_calibration_plan_steps
    from mobility.trips.group_day_trips.evaluation.model_entropy import ModelEntropy
    from mobility.trips.group_day_trips.evaluation.model_loss import ModelLoss
    from mobility.trips.group_day_trips.evaluation.model_trip_count_loss import ModelTripCountLoss
    from mobility.trips.group_day_trips.evaluation.trip_pattern_distribution import build_trip_pattern_distribution

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    reference_run = factory("weekday", scenario="default")
    reference = reference_run.frames["plan_steps"].with_columns(
        pl.lit(1).alias("time_seq_id"), pl.lit(1).alias("seq_step_index"), pl.lit("fr").alias("country")
    )
    observed = (reference.with_columns(
        pl.when(pl.col("mode") == "car").then(1.0).otherwise(pl.col("n_persons")).alias("n_persons")
    ) if different_observations else reference)
    expected_calibration = _FakeLazyFrameAsset(
        base_folder=tmp_path, name="calibration_reference",
        frame=to_calibration_plan_steps(reference.lazy()).collect(),
    )
    expected_entropy = _FakeLazyFrameAsset(
        base_folder=tmp_path, name="entropy_reference",
        frame=build_trip_pattern_distribution(reference.lazy()),
    )
    expected_trips = _FakeLazyFrameAsset(base_folder=tmp_path, name="trip_reference", frame=reference)
    monkeypatch.setattr(_FakeRun, "_get_expected_diagnostics_inputs", lambda self: SimpleNamespace(
        calibration_plan_steps=expected_calibration,
        trip_pattern_distribution=expected_entropy,
        population_weighted_plan_steps=expected_trips,
    ))

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.frames["plan_steps"] = observed
        run._iteration_plan_steps[1] = reference
        run._iteration_plan_steps[2] = observed
        run.frames["iteration_metrics"] = pl.DataFrame({
            "step": [2], "total_loss": [7.0], "trip_count_loss": [5.0],
            "activity_loss": [0.1], "distance_bin_loss": [0.2], "time_bin_loss": [0.3], "mode_loss": [0.4],
        })
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    views = {
        "calibration_loss": ["expected_marginals", "observed_marginals", "comparison", "metric_losses",
                             "total_loss", "marginal_losses", "total_loss_for_group", "summary"],
        "trip_pattern_entropy": ["expected_distribution", "observed_distribution", "comparison",
                                 "expected_entropy", "observed_entropy", "summary"],
        "trip_count_distribution": ["expected_distribution", "observed_distribution", "comparison",
                                    "total_loss", "summary"],
    }
    declarations = {
        f"{kind}_{view}": getattr(day_trip_outputs, kind)(
            view=view, **({"group_columns": ["mode"]} if view == "total_loss_for_group" else {})
        )
        for kind, choices in views.items() for view in choices
    }
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {
            "loss": day_trip_outputs.calibration_loss(),
            "recorded_loss": day_trip_outputs.calibration_loss(view="history", steps=2),
            "loss_steps": day_trip_outputs.calibration_loss(view="total_loss", steps=[1, 2]),
            "entropy_steps": day_trip_outputs.trip_pattern_entropy(view="summary", steps=[1, 2]),
            "trips_steps": day_trip_outputs.trip_count_distribution(view="summary", steps=[1, 2]),
            "by_mode": day_trip_outputs.calibration_loss(view="comparison", group_columns=["mode"]),
            "group_loss": day_trip_outputs.calibration_loss(view="total_loss_for_group", group_columns=["mode"]),
            "entropy": day_trip_outputs.trip_pattern_entropy(),
            "trips": day_trip_outputs.trip_count_distribution(),
            **declarations,
        })
    values = model_batch.compute()
    assert values["recorded_loss"]["total_loss"].to_list() == [7.0]
    assert values["recorded_loss"]["trip_count_loss"].to_list() == [5.0]
    assert values["loss"]["total_loss"][0] != 7.0
    if different_observations:
        assert values["loss"]["total_loss"][0] > 0.0
        assert values["entropy"]["entropy_gap"][0] != 0.0
    else:
        assert values["loss"]["total_loss"].to_list() == [0.0]
        assert values["entropy"]["entropy_gap"].to_list() == [0.0]
    assert set(values["by_mode"]["mode"]) == {"car", "walk"}
    assert (values["group_loss"]["total_loss_for_group"][0] > 0.0) == different_observations
    assert set(values["trips"]["trip_count_bin"]) == {"0", "1", "2", "3", "4", "5+"}
    assert values["loss"]["step"].to_list() == [2]
    loss_steps = values["loss_steps"].sort("step")
    assert loss_steps["step"].to_list() == [1, 2]
    assert loss_steps["total_loss"].to_list() == pytest.approx([0.0, values["loss"]["total_loss"][0]])
    entropy_steps = values["entropy_steps"].sort("step")
    assert entropy_steps["entropy_gap"].to_list() == pytest.approx([0.0, values["entropy"]["entropy_gap"][0]])
    trip_steps = values["trips_steps"].sort("step")
    assert trip_steps["step"].to_list() == [1, 2]
    assert trip_steps["trip_count_loss"][-1] == pytest.approx(values["trip_count_distribution_summary"]["trip_count_loss"][0])
    observed_calibration = SimpleNamespace(get=lambda: to_calibration_plan_steps(observed.lazy()), _get=lambda: to_calibration_plan_steps(observed.lazy()))
    observed_entropy = SimpleNamespace(get=lambda: build_trip_pattern_distribution(observed.lazy()).lazy(), _get=lambda: build_trip_pattern_distribution(observed.lazy()).lazy())
    calculators = {
        "calibration_loss": ModelLoss(expected_plan_steps=expected_calibration,
                                      observed_plan_steps=observed_calibration),
        "trip_pattern_entropy": ModelEntropy(expected_plan_steps=expected_entropy,
                                             observed_plan_steps=observed_entropy),
        "trip_count_distribution": ModelTripCountLoss(expected_plan_steps=reference.lazy(),
                                                        observed_plan_steps=observed.lazy(),
                                                        surveys=reference_run.surveys),
    }
    scope_columns = ["scenario", "sensitivity_case", "day_type", "replication", "step"]
    for kind, choices in views.items():
        for view in choices:
            kwargs = {"group_columns": ["mode"]} if view == "total_loss_for_group" else {}
            with asset_resolution_context():
                expected = getattr(calculators[kind], view)(**kwargs)
            if isinstance(expected, dict):
                expected = pl.DataFrame([expected])
            elif isinstance(expected, (float, int)):
                expected = pl.DataFrame({view: [expected]})
            actual = values[f"{kind}_{view}"].drop(scope_columns)
            assert_frame_equal(actual.sort(actual.columns), expected.sort(expected.columns),
                               check_exact=False, abs_tol=1e-12)

    expected_only = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    expected_only_batch = batch_for_model(expected_only, {"expected": day_trip_outputs.trip_pattern_entropy(view="expected_entropy")})
    assert expected_only_batch.explain()["simulation"].startswith("No simulation is required")
    assert expected_only_batch.compute()["expected"]["expected_entropy"].to_list() == pytest.approx(
        values["entropy"]["expected_entropy"].to_list()
    )
    calibration_override = to_calibration_plan_steps(reference.lazy()).collect()
    changed = pl.concat([reference, reference.head(1).with_columns(pl.lit(0, dtype=pl.Int64).alias("activity_seq_id"))])
    overridden = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    overridden_batch = batch_for_model(overridden, {
            "loss": day_trip_outputs.calibration_loss(view="observed_marginals", observed_plan_steps=calibration_override),
            "entropy": day_trip_outputs.trip_pattern_entropy(view="observed_entropy", observed_plan_steps=reference),
            "trips": day_trip_outputs.trip_count_distribution(view="observed_distribution", observed_plan_steps=reference),
            "changed": day_trip_outputs.trip_count_distribution(view="observed_distribution", observed_plan_steps=changed),
        })
    assert overridden_batch.explain()["simulation"].startswith("No simulation is required")
    custom = overridden_batch.compute()
    assert custom["loss"]["value"].sum() == 3.0
    assert custom["entropy"]["observed_entropy"].to_list() == pytest.approx(values["entropy"]["expected_entropy"].to_list())
    assert custom["trips"].filter(pl.col("trip_count_bin") == "0")["probability"].to_list() == [0.0]
    assert custom["changed"].filter(pl.col("trip_count_bin") == "0")["probability"][0] > 0.0
    custom_asset = _FakeLazyFrameAsset(base_folder=tmp_path, name="custom_plans", frame=changed)
    asset_model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    asset_model_batch = batch_for_model(asset_model, {"trips": day_trip_outputs.trip_count_distribution(
            view="observed_distribution", observed_plan_steps=custom_asset)})
    assert asset_model_batch.compute()["trips"].filter(pl.col("trip_count_bin") == "0")["probability"][0] > 0.0
    invalid = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    invalid_batch = batch_for_model(invalid, {"history": day_trip_outputs.calibration_loss(view="history", observed_plan_steps=calibration_override)})
    with pytest.raises(ValueError, match="history does not accept"):
        invalid_batch.explain()


def test_direct_run_table_requests_use_explicit_contexts(tmp_path):
    from mobility.trips.group_day_trips.core.run import Run

    fake = _run_factory(tmp_path)("weekday", scenario="default")
    run = object.__new__(Run)
    run.scenario_context = Scenario(name="default")._for_case(None, 0)
    run.replication = 0
    run.is_weekday = True
    run.parameters = fake.parameters
    run.pooled_run = None
    run._ensure_pooled_run = lambda: None
    run._table_asset = fake._table_asset

    values = run._resolve_run_tables({"plan_steps": None, "demand_groups": None})

    assert values["plan_steps"].height == 2
    assert values["demand_groups"].height == 2
    assert "scenario" not in values["plan_steps"].columns
    assert "replication" not in values["demand_groups"].columns


def test_routing_outputs_are_graph_only_and_distinguish_route_inputs(tmp_path, monkeypatch):
    from shapely.geometry import Point
    from mobility.trips.group_day_trips.evaluation.routing_evaluation import RoutingEvaluation

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    graph = _FakeLazyFrameAsset(base_folder=tmp_path, name="routing_graph", frame=pl.DataFrame({"x": [1]}))
    mode = SimpleNamespace(inputs={
        "parameters": SimpleNamespace(name="car"),
        "travel_costs": SimpleNamespace(congested_path_graph=graph),
    })
    calculations = []

    def calculate(self, routes):
        calculations.append(routes[0]["origin"]["lon"])
        return gpd.GeoDataFrame({"distance": [1.0]}, geometry=[Point(routes[0]["origin"]["lon"], 1)], crs="EPSG:4326")

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.modes = []
        run.iteration_transport_cost_assets = [SimpleNamespace(modes=[mode]) for _ in range(run.parameters.run.n_steps)]
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(RoutingEvaluation, "calculate", calculate)
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    def reject_simulation(*args, **kwargs):
        raise AssertionError("A graph-only routing export must not resolve run tables.")
    monkeypatch.setattr(_FakeRun, "create_and_get_asset", reject_simulation)
    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", reject_simulation)
    def route(lon):
        return [{"origin": {"name": "a", "lon": lon, "lat": 1},
                 "destination": {"name": "b", "lon": 2, "lat": 2}}]
    destination = tmp_path / "route.gpkg"
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {
            "first": day_trip_outputs.routing(route(1)),
            "export": day_trip_outputs.routing(route(1), destination=destination),
            "second": day_trip_outputs.routing(route(3)),
        })
    plan = model_batch.explain()
    assert plan["outputs"]["export"]["exports"] == [str(destination)]
    assert plan["simulation"].startswith("No simulation is required")
    assert not destination.exists()
    values = model_batch.compute()
    assert calculations == [1, 3]
    assert values["first"].geometry.iloc[0].x == 1
    assert values["second"].geometry.iloc[0].x == 3
    assert values["export"] == destination
    assert destination.exists()
    assert gpd.read_file(destination).geometry.iloc[0].x == 1

    def fail_parameters(self, recursive=True):
        raise RuntimeError("parameter report failed")

    monkeypatch.setattr(_FakeRun, "parameters_dataframe", fail_parameters, raising=False)
    failed_destination = tmp_path / "failed.gpkg"
    failing = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    failing_batch = batch_for_model(failing, {"export": day_trip_outputs.routing(route(1), destination=failed_destination),
                 "parameters": day_trip_outputs.parameters()})
    with pytest.raises(RuntimeError, match="parameter report failed"):
        failing_batch.compute()
    assert not failed_destination.exists()


def test_network_outputs_share_graph_work_and_do_not_advance_runs(tmp_path, monkeypatch):
    from shapely.geometry import Point
    from mobility.trips.group_day_trips.evaluation.public_transport_network_evaluation import PublicTransportNetworkEvaluation
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsRunParameters

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    graph = _FakeLazyFrameAsset(base_folder=tmp_path, name="transit_graph", frame=pl.DataFrame({"x": [1]}))
    travel_costs = SimpleNamespace(intermodal_graph=SimpleNamespace(public_transport_graph=graph))
    mode = SimpleNamespace(inputs={"parameters": SimpleNamespace(name="walk/public_transport/walk"),
                                   "travel_costs": travel_costs})
    calculations = []

    def calculate(self):
        calculations.append(True)
        return gpd.GeoDataFrame({"time": [1.0]}, geometry=[Point(1, 2)], crs="EPSG:4326")

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.modes = []
        run.iteration_transport_cost_assets = [SimpleNamespace(modes=[mode]) for _ in range(run.parameters.run.n_steps)]
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(PublicTransportNetworkEvaluation, "calculate", calculate)
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    def reject_run_tables(*args, **kwargs):
        raise AssertionError("A transit network export must not resolve run tables.")
    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", reject_run_tables)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=2, seeds=[0, 1])),

    )
    model_batch = batch_for_model(model, {"network": day_trip_outputs.public_transport_network(),
                 "exports": day_trip_outputs.public_transport_network(destination=tmp_path / "transit-{replication}.gpkg")})
    plan = model_batch.explain()
    assert plan["simulation"].startswith("No simulation is required")
    assert "exports" in plan["outputs"]["network"]["shared_with"]
    assert not (tmp_path / "transit-0.gpkg").exists()
    values = model_batch.compute()
    networks = values["network"]
    assert set(networks) == {("default", "base", "weekday", 0), ("default", "base", "weekday", 1)}
    assert networks[("default", "base", "weekday", 1)]["replication"].tolist() == [1]
    assert calculations == [True]
    for replication in (0, 1):
        path = values["exports"][("default", "base", "weekday", replication)]
        assert path == tmp_path / f"transit-{replication}.gpkg"
        assert gpd.read_file(path)["replication"].tolist() == [replication]


def test_transit_network_uses_each_scenarios_resolved_graph(tmp_path, monkeypatch):
    from shapely.geometry import Point
    from mobility.trips.group_day_trips.evaluation.public_transport_network_evaluation import PublicTransportNetworkEvaluation

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    graphs = {
        name: _FakeLazyFrameAsset(base_folder=tmp_path, name=name, frame=pl.DataFrame({"x": [value]}))
        for name, value in (("default", 1), ("test", 2))
    }

    def build(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            mode = SimpleNamespace(inputs={
                "parameters": SimpleNamespace(name="walk/public_transport/walk"),
                "travel_costs": SimpleNamespace(intermodal_graph=SimpleNamespace(public_transport_graph=graphs[scenario.name])),
            })
            run.modes = []
            run.iteration_transport_cost_assets = [SimpleNamespace(modes=[mode])]
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    def calculate(self):
        graph = self.results.modes[0].inputs["travel_costs"].intermodal_graph.public_transport_graph
        x = 1 if graph is graphs["default"] else 2
        return gpd.GeoDataFrame({"time": [1.0]}, geometry=[Point(x, 1)], crs="EPSG:4326")

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    monkeypatch.setattr(PublicTransportNetworkEvaluation, "calculate", calculate)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"network": day_trip_outputs.public_transport_network()})
    networks = model_batch.compute()["network"]
    assert networks[("default", "base", "weekday", 0)].geometry.iloc[0].x == 1
    assert networks[("test", "base", "weekday", 0)].geometry.iloc[0].x == 2


def test_car_traffic_output_preserves_selected_steps(tmp_path, monkeypatch):
    from shapely.geometry import Point
    from mobility.trips.group_day_trips.evaluation.car_traffic_evaluation import CarTrafficEvaluation

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    graph = _FakeLazyFrameAsset(base_folder=tmp_path, name="road_graph", frame=pl.DataFrame({"x": [1]}))
    mode = SimpleNamespace(inputs={"parameters": SimpleNamespace(name="car"),
                                   "travel_costs": SimpleNamespace(modified_path_graph=graph)})
    calculations = []
    requirements_seen = []
    captured_flows = object()
    original_table = _FakeRunTable.create_and_get_asset

    def reject_cost_table(table):
        if table.table_name == "costs":
            pytest.fail("Car traffic should not materialize OD costs")
        return original_table(table)

    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", reject_cost_table)

    def calculate(self, iteration):
        assert self.results.road_flow_asset is captured_flows
        calculations.append(iteration)
        return gpd.GeoDataFrame({"time": [float(iteration)]}, geometry=[Point(iteration, 1)], crs="EPSG:4326")

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.modes = []
        run.iteration_transport_cost_assets = [SimpleNamespace(modes=[mode], congestion_flows=InMemoryAsset({"step": step}))
                                               for step in range(1, run.parameters.run.n_steps + 1)]
        class Coordinator(InMemoryAsset):
            def __init__(self):
                super().__init__({"test": "traffic-graph"})
                self.runs = {scenarios[0].scenario_id: run}
                self.parameters = SimpleNamespace(run=SimpleNamespace(n_steps=2),
                                                  outputs=SimpleNamespace(checkpoint_each_step=False))
            def _advance_pooled_run_step(self):
                pass
            def get(self, *, step_consumer=None, requirements=None):
                from mobility.runtime.assets.resolver import get_current_asset_resolver
                resolver = get_current_asset_resolver()
                requirements_seen.append(requirements)
                previous = resolver.active_pooled_run, resolver.simulation_step_result
                try:
                    resolver.active_pooled_run = self
                    resolver.simulation_step_result = SimpleNamespace(congestion_flows_by_run_key={run.pooled_run_key: captured_flows})
                    for step in (1, 2):
                        step_consumer(step, None)
                finally:
                    resolver.active_pooled_run, resolver.simulation_step_result = previous
            _get = get
        coordinator = Coordinator()
        run.pooled_run = coordinator
        return coordinator

    monkeypatch.setattr(CarTrafficEvaluation, "calculate", calculate)
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"traffic": day_trip_outputs.car_traffic(steps=[1, 2])})
    plan = model_batch.explain()
    assert "costs" not in plan["outputs"]["traffic"]["inputs"]
    traffic = model_batch.compute()["traffic"]
    assert set(traffic) == {("default", "base", "weekday", 0, 1), ("default", "base", "weekday", 0, 2)}
    assert traffic[("default", "base", "weekday", 0, 2)]["step"].tolist() == [2]
    assert calculations == [1, 2]
    assert requirements_seen[0].traffic_steps == frozenset({1, 2})


def test_travel_cost_reference_output_shares_table_and_plot(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.evaluation.travel_costs_evaluation import TravelCostsEvaluation

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    joins = []

    def join_zones(self, reference, zones):
        joins.append(True)
        return reference.with_columns(pl.lit("z1").alias("from"), pl.lit("z3").alias("to"))

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run._iteration_costs[2] = run._iteration_costs[2].with_columns(
            pl.lit(2.0).alias("time"), pl.lit(10.0).alias("distance")
        )
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(TravelCostsEvaluation, "join_transport_zone_ids", join_zones)
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    reference = [{"source": "survey", "origin": {"name": "a", "lon": 1, "lat": 1},
                  "destination": {"name": "b", "lon": 2, "lat": 2}, "departure_hour": 8,
                  "travel_costs": [{"mode": "car", "time": 1.0, "distance": 8.0}]}]
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"table": day_trip_outputs.travel_costs(reference),
                 "plot": day_trip_outputs.travel_costs(reference, output="plot")})
    plan = model_batch.explain()
    assert plan["outputs"]["plot"]["type"] == "plot"
    assert "plot" in plan["outputs"]["table"]["shared_with"]
    values = model_batch.compute()
    assert values["table"]["time_model"].to_list() == [2.0]
    assert values["table"]["scenario"].to_list() == ["default"]
    assert len(values["plot"].data) == 1
    assert joins == [True]


def test_travel_cost_output_matches_real_zone_mapping_and_exports_svg(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.evaluation.travel_costs_evaluation import TravelCostsEvaluation

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    run = factory("weekday", scenario="default")
    points = gpd.GeoSeries(gpd.points_from_xy([2.35, 2.45], [48.85, 48.85]), crs="EPSG:4326").to_crs("EPSG:3035")
    zones = gpd.GeoDataFrame(
        {"transport_zone_id": ["z1", "z3"], "local_admin_unit_id": ["fr001", "fr001"],
         "is_inner_zone": [True, True]}, geometry=points.buffer(500), crs="EPSG:3035",
    ).to_crs("EPSG:4326")
    run.population.transport_zones.frame = zones
    run._iteration_costs[2] = run._iteration_costs[2].with_columns(
        pl.lit(2.0).alias("time"), pl.lit(10.0).alias("distance")
    )

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    reference = [{"source": "survey", "origin": {"name": "A", "lon": 2.35, "lat": 48.85},
                  "destination": {"name": "B", "lon": 2.45, "lat": 48.85}, "departure_hour": 8,
                  "travel_costs": [{"mode": "car", "time": 1.0, "distance": 8.0},
                                   {"mode": "bicycle", "time": 0.8, "distance": 8.0}]}]
    path = tmp_path / "costs.svg"
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"table": day_trip_outputs.travel_costs(reference),
                 "plot": day_trip_outputs.travel_costs(reference, output="plot"),
                 "export": day_trip_outputs.travel_costs(reference, output="plot", destination=path)})
    values = model_batch.compute()
    expected = TravelCostsEvaluation().compare(reference, run._iteration_costs[2], zones)
    actual = values["table"].drop(["scenario", "sensitivity_case", "day_type", "replication", "step"])
    assert_frame_equal(actual, expected)
    assert actual.select("from", "to", "mode").rows() == [("z1", "z3", "car")]
    assert values["export"] == path
    assert "<svg" in path.read_text(encoding="utf-8")






def test_modal_share_animation_is_batched_and_exports_after_computation(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import animation

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    frames = []

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        runs = {scenario.scenario_id: factory(day_type.value, scenario=scenario.name, replication=replication)
                for scenario in scenarios}
        return SimpleNamespace(runs=runs)

    def render(results, values, **options):
        frames.append((values["step"].unique().sort().to_list(), options["mode"], values["gap"].to_list()))
        return b"GIF89a-test"

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    monkeypatch.setattr(animation, "_animation_bytes", render)
    destination = tmp_path / "{scenario}-{mode}.gif"
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"animation": day_trip_outputs.modal_share_delta_animation(
            reference=("scenario", "default"), modes=["car", "public_transport", "bicycle"], steps=[1, 2], destination=destination,
        )})
    all_zones = model._metric_builder.modal_share_delta_animation(
        reference=("scenario", "default"), modes=["car"], steps=[1, 2],
    )
    inner_zones = model._metric_builder.modal_share_delta_animation(
        reference=("scenario", "default"), modes=["car"], steps=[1, 2], inner_zones_only=True,
    )
    assert all_zones.metric.inputs_hash != inner_zones.metric.inputs_hash
    plan = model_batch.explain()
    assert plan["outputs"]["animation"]["type"] == "artifact"
    assert not (tmp_path / "test-car.gif").exists()
    result = model_batch.compute()["animation"]
    assert result[("test", "base", "weekday", "car")] == tmp_path / "test-car.gif"
    assert result[("test", "base", "weekday", "public_transport")] == tmp_path / "test-public_transport.gif"
    assert result[("test", "base", "weekday", "bicycle")] == tmp_path / "test-bicycle.gif"
    assert (tmp_path / "test-car.gif").read_bytes() == b"GIF89a-test"
    assert {mode for _, mode, _ in frames} == {"car", "public_transport", "bicycle"}
    assert all(steps == [1, 2] for steps, _, _ in frames)
    assert all(gap == 0.0 for _, mode, gaps in frames if mode == "bicycle" for gap in gaps)


def test_configured_zone_maps_share_metrics_and_keep_steps_and_scopes(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import zone_map

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    calls = []

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        runs = {scenario.scenario_id: factory(day_type.value, scenario=scenario.name, replication=replication)
                for scenario in scenarios}
        for scenario in scenarios:
            if scenario.name == "test":
                run = runs[scenario.scenario_id]
                for step in (1, 2):
                    run._iteration_plan_steps[step] = run._iteration_plan_steps[step].with_columns(
                        pl.when(pl.col("demand_group_id") == 2).then(pl.lit("car"))
                        .otherwise(pl.col("mode")).alias("mode")
                    )
        return SimpleNamespace(runs=runs)

    class FakeMaps:
        def __init__(self, zones, **options):
            calls.append(("init", options))

        def metric(self, values, **options):
            calls.append((values, options))
            return options["frame_title"]

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    monkeypatch.setattr(zone_map, "TransportZoneMaps", FakeMaps)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {
            "values": day_trip_outputs.trip_count(
                by_zone="home_zone", by_variable="mode", normalize_by="metric_total", normalize_scope="zone",
                reference=("scenario", "default"), steps="all"),
            "maps": day_trip_outputs.zone_map(
                metric="modal_share", mode="car", reference=("scenario", "default"), steps="all",
                inner_zones_only=True, color_range=0.25, max_labels=7),
            "absent_mode": day_trip_outputs.zone_map(
                metric="modal_share", mode="bicycle", reference=("scenario", "default"), steps="all",
                inner_zones_only=True, color_range=0.25, max_labels=7),
            "automatic": day_trip_outputs.zone_map(
                metric="modal_share", mode="bicycle", reference=("scenario", "default"), steps=1,
                inner_zones_only=True),
        })
    assert "absent_mode" in model_batch.explain()["outputs"]["maps"]["shared_with"]
    values = model_batch.compute()
    maps = values["maps"]
    assert set(maps) == {("test", "base", "weekday", 1), ("test", "base", "weekday", 2)}
    assert calls[0][1]["max_labels"] == 7
    map_calls = [call for call in calls if isinstance(call[0], pl.DataFrame)]
    assert all(call[1]["range_color"] == (-25.0, 25.0) for call in map_calls[:-1])
    assert all(call[1]["inner_zones_only"] for call in map_calls)
    assert all("global change +33.33 pp" in call[1]["frame_title"] for call in map_calls[:2])
    assert map_calls[-1][0]["gap"].to_list() == [0.0, 0.0]
    assert map_calls[-1][1]["range_color"] == (-1.0, 1.0)


def test_distance_map_includes_unused_zones_and_uses_resident_population(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import zone_map

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    captured = []

    def build(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        zones = run.population.transport_zones
        zones.frame.loc[len(zones.frame)] = ["z3", "fr001", False, None]
        run.frames["demand_groups"] = run.frames["demand_groups"].with_columns(pl.lit(2.0).alias("n_persons"))
        run._iteration_plan_steps[1] = run._iteration_plan_steps[1].with_columns(
            pl.lit(2.0).alias("n_persons"),
            pl.when(pl.col("demand_group_id") == 1).then(10.0).otherwise(8.0).alias("distance"),
        )
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            captured.append((values.sort("transport_zone_id"), kwargs))
            return "map"

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"map": day_trip_outputs.zone_map(metric="travel_distance", steps=1,
                   normalize_by="person_count", normalize_scope="zone", inner_zones_only=True, labels=False)})
    model_batch.compute()
    values, options = captured[0]
    assert values["transport_zone_id"].to_list() == ["z1", "z2", "z3"]
    assert values["travel_distance_per_person"].to_list() == pytest.approx([10.0, 8.0, 0.0])
    assert options["range_color"] == pytest.approx((8.0, 10.0))
    assert "global value 9.00" in options["frame_title"]


@pytest.mark.parametrize("relative_first", [False, True])
def test_scenario_emissions_map_matches_weighted_absolute_and_relative_deltas(tmp_path, monkeypatch, relative_first):
    from mobility.trips.group_day_trips.results import zone_map

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    captured = []

    def build(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            current = scenario.name == "test"
            run.frames["demand_groups"] = run.frames["demand_groups"].with_columns(pl.lit(2.0).alias("n_persons"))
            run._iteration_plan_steps[1] = run._iteration_plan_steps[1].drop("ghg_emissions_per_trip").with_columns(
                pl.when(pl.col("demand_group_id") == 1).then(2.0 if current else 1.0)
                .otherwise(1.0).alias("n_persons")
            )
            costs = run.frames["costs"].with_columns(
                pl.when(pl.col("mode") == "car").then(5.0).otherwise(0.0 if current else 2.0)
                .alias("ghg_emissions_per_trip")
            )
            run.frames["costs"] = costs
            run._iteration_costs[1] = costs
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            captured.append(values.sort("transport_zone_id"))
            return "map"

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    common = dict(metric="ghg_emissions", normalize_by="person_count", normalize_scope="zone",
                  reference=("scenario", "default"), steps=1)
    declarations = {"absolute": day_trip_outputs.zone_map(**common),
                    "relative": day_trip_outputs.zone_map(**common, change="relative")}
    if relative_first:
        declarations = dict(reversed(list(declarations.items())))
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, declarations)
    model_batch.compute()
    if relative_first:
        captured.reverse()
    assert captured[0]["ghg_emissions_per_person"].to_list() == pytest.approx([5.0, 0.0])
    assert captured[0]["ghg_emissions_per_person_reference"].to_list() == pytest.approx([2.5, 1.0])
    assert captured[0]["gap"].to_list() == pytest.approx([2.5, -1.0])
    assert captured[1]["relative_gap"].to_list() == pytest.approx([1.0, -1.0])
    assert captured[0]["global_value"].to_list() == pytest.approx([0.75, 0.75])
    assert captured[1]["global_value"].to_list() == pytest.approx([3 / 7, 3 / 7])


def test_scenario_car_share_map_includes_unused_zones(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import zone_map

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    captured = []

    def build(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            zones = run.population.transport_zones
            if "z3" not in zones.frame["transport_zone_id"].values:
                zones.frame.loc[len(zones.frame)] = ["z3", "fr001", True, None]
            steps = run._iteration_plan_steps[1]
            first = steps.filter(pl.col("demand_group_id") == 1)
            second = steps.filter(pl.col("demand_group_id") == 2)
            current = scenario.name == "test"
            run._iteration_plan_steps[1] = pl.concat([
                first.with_columns(pl.lit("car").alias("mode"), pl.lit(3.0 if current else 1.0).alias("n_persons")),
                first.with_columns(pl.lit("walk").alias("mode"), pl.lit(1.0).alias("n_persons")),
                second.with_columns(pl.lit("walk" if current else "car").alias("mode"), pl.lit(2.0).alias("n_persons")),
            ])
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            captured.append(values.sort("transport_zone_id"))
            return "map"

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"map": day_trip_outputs.zone_map(metric="modal_share", mode="car",
                   reference=("scenario", "default"), steps=1)})
    model_batch.compute()
    assert captured[0]["transport_zone_id"].to_list() == ["z1", "z2", "z3"]
    assert captured[0]["trip_count_share"].to_list() == pytest.approx([0.75, 0.0, 0.0])
    assert captured[0]["trip_count_share_reference"].to_list() == pytest.approx([0.5, 1.0, 0.0])
    assert captured[0]["gap"].to_list() == pytest.approx([25.0, -100.0, 0.0])


def test_scenario_zone_map_counts_pairs_when_zone_is_absent_on_both_sides(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsRunParameters
    from mobility.trips.group_day_trips.results import zone_map

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    captured = []

    def build(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            zones = run.population.transport_zones
            if "z3" not in zones.frame["transport_zone_id"].values:
                zones.frame.loc[len(zones.frame)] = ["z3", "fr001", True, None]
            steps = run._iteration_plan_steps[1]
            if replication == 0:
                steps = steps.filter(pl.col("demand_group_id") != 2)
            elif scenario.name == "test":
                steps = steps.with_columns(
                    pl.when(pl.col("demand_group_id") == 2).then(pl.col("n_persons") * 2)
                    .otherwise(pl.col("n_persons")).alias("n_persons")
                )
            run._iteration_plan_steps[1] = steps
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            captured.append(values)
            return "map"

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=2, seeds=[0, 1])),
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"map": day_trip_outputs.zone_map(metric="trip_count", reference=("scenario", "default"), steps=1),
                 "table": day_trip_outputs.trip_count(by_zone="home_zone", reference=("scenario", "default"), steps=1)})
    result = model_batch.compute()
    row = captured[0].filter(pl.col("transport_zone_id") == "z2").row(0, named=True)
    assert row["gap"] == pytest.approx(0.5)
    assert row["gap_std"] == pytest.approx(2 ** -0.5)
    assert row["n_pairs"] == 2
    never_used = captured[0].filter(pl.col("transport_zone_id") == "z3").row(0, named=True)
    assert never_used["gap"] == 0.0
    assert never_used["gap_std"] == 0.0
    assert never_used["n_pairs"] == 2
    table_row = result["table"].filter(pl.col("home_zone_id") == "z2").row(0, named=True)
    assert table_row["gap"] == pytest.approx(row["gap"])
    assert table_row["gap_std"] == pytest.approx(row["gap_std"])
    assert table_row["n_replications"] == 2
    absent_table_row = result["table"].filter(pl.col("home_zone_id") == "z3").row(0, named=True)
    assert absent_table_row["gap"] == 0.0
    assert absent_table_row["n_pairs"] == 2


def test_public_transport_zone_map_combines_route_modes_before_comparison(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import animation, zone_map

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    captured = []

    def build(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            steps = run._iteration_plan_steps[1]
            car = steps.filter(pl.col("demand_group_id") == 1)
            transit = steps.filter(pl.col("demand_group_id") == 2).with_columns(pl.lit(1, dtype=pl.Int64).alias("demand_group_id"))
            if scenario.name == "test":
                steps = pl.concat([car, transit.with_columns(pl.lit("walk/public_transport/walk").alias("mode")),
                                   transit.with_columns(pl.lit("bicycle/public_transport/walk").alias("mode"))])
            else:
                steps = pl.concat([car, transit.with_columns(pl.lit("walk/public_transport/walk").alias("mode"))])
            run._iteration_plan_steps[1] = steps
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            captured.append((values, kwargs))
            return "map"

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    animations = []
    monkeypatch.setattr(animation, "_animation_bytes",
                        lambda results, values, **kwargs: animations.append(values) or b"GIF")
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"map": day_trip_outputs.zone_map(metric="modal_share", mode="public_transport",
                   reference=("scenario", "default"), steps=1),
                 "animation": day_trip_outputs.modal_share_delta_animation(
                     modes=["public_transport"], reference=("scenario", "default"), steps=1),
                 "count_animation": day_trip_outputs.modal_share_delta_animation(
                     modes=["public_transport"], reference=("scenario", "default"), steps=1,
                     value_type="n_trips_delta")})
    model_batch.compute()
    values, options = captured[0]
    row = values.filter(pl.col("transport_zone_id") == "z1").row(0, named=True)
    assert row["gap"] == pytest.approx((0.5 - 1 / 3) * 100)
    assert row["gap_std"] is None
    assert row["n_pairs"] == 1
    assert "global change +16.67 pp" in options["frame_title"]
    transit_zone = animations[0].filter(pl.col("home_zone_id") == "z1")
    assert transit_zone["gap"].to_list() == pytest.approx([0.5 - 1 / 3])
    assert transit_zone["global_gap"].to_list() == pytest.approx([0.5 - 1 / 3])
    count_zone = animations[1].filter(pl.col("home_zone_id") == "z1")
    assert count_zone["gap"].to_list() == pytest.approx([1.0])
    assert count_zone["global_gap"].to_list() == pytest.approx([1.0])


def test_zone_map_renders_actual_inner_zone_geometry(tmp_path):
    from shapely.geometry import box

    results = _results(tmp_path, n_replications=1)
    zones = results.transport_zones
    zones.frame = gpd.GeoDataFrame(
        zones.frame.drop(columns="geometry").assign(is_inner_zone=[True, False], local_admin_unit_name=["Town", "Town"]),
        geometry=[box(0, 0, 1000, 1000), box(3000, 0, 4000, 1000)], crs="EPSG:3035",
    )
    figure = resolve_for_test(results.metrics.zone_map(
        metric="trip_count", steps=1, inner_zones_only=True, labels=False,
    ))
    locations = [str(location) for trace in figure.data if getattr(trace, "locations", None) is not None
                 for location in trace.locations]
    assert locations == ["z1"]


def test_zone_map_global_per_person_uses_selected_population(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import zone_map

    results = _results(tmp_path, n_replications=1)
    results.transport_zones.frame.loc[1, "is_inner_zone"] = False
    calls = []

    class FakeMaps:
        def __init__(self, zones, **options):
            pass

        def metric(self, values, **options):
            calls.append(options)
            return options["frame_title"]

    monkeypatch.setattr(zone_map, "TransportZoneMaps", FakeMaps)
    resolve_for_test(results.metrics.zone_map(
        metric="trip_count", steps=1, normalize_by="person_count", normalize_scope="zone",
        inner_zones_only=True,
    ))
    assert "global value 1.00" in calls[0]["frame_title"]
    resolve_for_test(results.metrics.zone_map(
        metric="trip_count", by_zone="origin_zone", steps=1, inner_zones_only=True,
    ))
    assert "global value 2.00" in calls[1]["frame_title"]
    resolve_for_test(results.metrics.zone_map(
        metric="trip_count", by_zone="origin_zone", steps=1, inner_zones_only=True,
        normalize_by="person_count", normalize_scope="zone",
    ))
    assert "global value 1.00" in calls[2]["frame_title"]


def test_zone_map_masks_outliers_without_changing_metric_table(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import zone_map

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    frames = []
    ranges = []

    class FakeMaps:
        def __init__(self, zones, **options):
            pass

        def metric(self, values, **options):
            frames.append(values.sort("transport_zone_id"))
            ranges.append(options["range_color"])
            return options["frame_title"]

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        ids = [f"z{number}" for number in range(1, 6)]
        run.population.transport_zones.frame = pd.DataFrame({
            "transport_zone_id": ids, "local_admin_unit_id": ["fr001"] * 5,
            "is_inner_zone": [True] * 5, "geometry": [None] * 5,
        })
        groups = pl.concat([run.frames["demand_groups"].head(1)] * 5).with_columns(
            pl.Series("demand_group_id", [1, 2, 3, 4, 5], dtype=pl.Int64),
            pl.Series("home_zone_id", ids), pl.lit(1.0).alias("n_persons"),
        )
        plans = pl.concat([run._iteration_plan_steps[1].head(1)] * 5).with_columns(
            pl.Series("demand_group_id", [1, 2, 3, 4, 5], dtype=pl.Int64),
            pl.Series("from", ids), pl.Series("distance", [1.0, 2.0, 3.0, 4.0, 100.0]),
            pl.lit(1.0).alias("n_persons"),
        )
        run.frames["demand_groups"] = groups
        run._iteration_plan_steps[1] = plans
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    monkeypatch.setattr(zone_map, "TransportZoneMaps", FakeMaps)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"table": day_trip_outputs.travel_distance(by_zone="home_zone", steps=1),
                 "map": day_trip_outputs.zone_map(metric="travel_distance", steps=1, mask_outliers=True),
                 "clamped": day_trip_outputs.zone_map(metric="travel_distance", steps=1,
                                                        clamp_outliers=True, outlier_quantile=0.75)})
    values = model_batch.compute()
    assert values["table"].sort("home_zone_id")["travel_distance"].to_list() == [1.0, 2.0, 3.0, 4.0, 100.0]
    assert frames[0]["travel_distance"].to_list() == [1.0, 2.0, 3.0, 4.0, None]
    assert ranges[1] == pytest.approx((2.0, 4.0))






def test_mean_utility_is_weighted_from_saved_plans_per_replication(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsRunParameters

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    original = _FakeRunTable.create_and_get_asset

    def table(table_asset):
        if table_asset.table_name == "plans":
            return table_asset.run.saved_plans[table_asset.iteration]
        return original(table_asset)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        run.saved_plans = {1: pl.DataFrame({
            "demand_group_id": [1, 1, 2], "n_persons": [1.0, 1.0, 1.0],
            "utility": [1.0 + replication, 3.0 + replication, 4.0 + replication],
        })}
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(_FakeRunTable, "create_and_get_asset", table)
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=2, seeds=[0, 1])),

    )
    model_batch = batch_for_model(model, {"mean": day_trip_outputs.mean_utility(steps=1),
                 "per_replication": day_trip_outputs.mean_utility(steps=1, per_replication=True)})
    values = model_batch.compute()
    first_zone = values["mean"].filter(pl.col("home_zone_id") == "z1")
    assert first_zone["mean_utility"].to_list() == [2.5]
    assert first_zone["n_replications"].to_list() == [2]
    per_replication = values["per_replication"].filter(pl.col("home_zone_id") == "z1").sort("replication")
    assert per_replication["mean_utility"].to_list() == [2.0, 3.0]




def test_relative_scenario_delta_uses_paired_reference_values(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            if scenario.name == "test":
                run._iteration_plan_steps[1] = run._iteration_plan_steps[1].with_columns(
                    (pl.col("n_persons") * 2).alias("n_persons")
                )
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"delta": day_trip_outputs.trip_count(
            by_zone="home_zone", by_variable="mode", steps=1,
            reference=("scenario", "default"),
        )})
    result = model_batch.compute()["delta"]
    assert result.filter(pl.col("home_zone_id") == "z1")["gap"].to_list() == [2.0, 0.0]
    assert result.filter(pl.col("home_zone_id") == "z1")["relative_gap"].to_list() == [1.0, None]


def test_modal_share_evolution_aggregates_public_transport_before_normalization(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, replication=replication)
            if scenario.name == "test":
                for step in (1, 2):
                    frame = run._iteration_plan_steps[step]
                    car = frame.filter(pl.col("demand_group_id") == 1)
                    transit = frame.filter(pl.col("demand_group_id") == 2)
                    run._iteration_plan_steps[step] = pl.concat([
                        car, transit.with_columns(pl.lit("walk/public_transport/walk").alias("mode")),
                        transit.with_columns(pl.lit("bicycle/public_transport/walk").alias("mode")),
                    ])
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],

    )
    model_batch = batch_for_model(model, {"shares": day_trip_outputs.modal_share_evolution(
                     steps=[1, 2], modes=["car", "public_transport"]),
                 "delta": day_trip_outputs.modal_share_evolution(
                     reference=("scenario", "default"), steps=1,
                     modes=["car", "public_transport"]),
                 "share_plot": day_trip_outputs.modal_share_evolution(
                     steps=1, modes=["car", "public_transport"], output="plot"),
                 "delta_plot": day_trip_outputs.modal_share_evolution(
                     reference=("scenario", "default"), steps=1,
                     modes=["car", "public_transport"], output="plot")})
    values = model_batch.compute()
    transit = values["shares"].filter((pl.col("scenario") == "test") & (pl.col("mode") == "public_transport"))
    assert transit["modal_share"].to_list() == [0.5, 0.5]
    assert transit["mode_label"].to_list() == ["Public transport", "Public transport"]
    delta = values["delta"].filter(pl.col("mode") == "public_transport")
    assert delta["modal_share_delta"].to_list() == [0.5]
    assert delta["n_pairs"].to_list() == [1]
    assert delta["modal_share_delta_std"].to_list() == [None]
    assert delta["n_trips_delta_std"].to_list() == [None]
    assert values["shares"].filter((pl.col("scenario") == "test") & (pl.col("step") == 1))["mode"].to_list() == ["public_transport", "car"]
    assert values["share_plot"].data[0].marker.color == "#EF4B3E"
    assert values["delta_plot"].data[0].type == "scatter"
    assert values["delta_plot"].layout.yaxis.tickformat == ".1f"


def test_outputs_compare_sensitivity_cases_in_same_scenario(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import animation, zone_map

    case = SensitivityCase(
        case_id="car_1", parameter_name="car.cost", parameter_label="Car cost",
        variation_type="relative", variation_value=-0.2, variation_label="-20%",
    )
    results = _TestResultScope(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    results._validate_model_scope = lambda: None
    for chart_type in ("line", "stacked_bar"):
        figure = resolve_for_test(results.metrics.modal_share_evolution(
            steps=[1, 2], modes=["car"], show_sensitivity=True,
            chart_type=chart_type, output="plot",
        ))
        assert len(figure.data) == 2
        assert all(list(trace.x) == [1, 2] for trace in figure.data)
        assert len({trace.xaxis for trace in figure.data}) == 2
    for context in results.run_contexts:
        if context.sensitivity_case_id == "car_1":
            context.run._iteration_plan_steps[1] = context.run._iteration_plan_steps[1].with_columns(
                pl.when(pl.col("mode") == "car").then(pl.col("n_persons") * 2)
                .otherwise(pl.col("n_persons")).alias("n_persons")
            )
    comparison = resolve_for_test(results.metrics.modal_share_evolution(
        reference=("scenario", "default", "base"), steps=1, modes=["car"],
    )).filter(pl.col("sensitivity_case") == "car_1")
    assert comparison["modal_share"].to_list() == pytest.approx([0.8])
    assert comparison["modal_share_reference"].to_list() == pytest.approx([2 / 3])
    assert comparison["modal_share_delta"].to_list() == pytest.approx([0.8 - 2 / 3])
    reference = ("scenario", "default", "base")
    counts = resolve_for_test(results.metrics.trip_count(by_zone="home_zone", reference=reference, steps=1))
    changed = counts.filter((pl.col("sensitivity_case") == "car_1") & (pl.col("home_zone_id") == "z1"))
    assert changed["gap"].to_list() == [2.0]
    assert changed["reference_source"].to_list() == ["scenario:default:base"]
    groups = resolve_for_test(results.metrics.demand_group_metric(metric="trip_count", reference=reference, steps=1))
    changed_group = groups.filter((pl.col("sensitivity_case") == "car_1") & (pl.col("home_zone_id") == "z1"))
    assert changed_group["gap"].to_list() == [1.0]

    maps = []
    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            maps.append(values)
            return "map"
    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    resolve_for_test(results.metrics.zone_map(metric="trip_count", reference=reference, steps=1, show_sensitivity=True))
    assert any(frame.filter(pl.col("sensitivity_case") == "car_1").filter(
        pl.col("transport_zone_id") == "z1")["gap"].to_list() == [2.0] for frame in maps)

    frames = []
    monkeypatch.setattr(animation, "_animation_bytes", lambda results, values, **kwargs: frames.append(values) or b"GIF")
    resolve_for_test(results.metrics.modal_share_delta_animation(reference=reference, modes=["car"], steps=1,
                                                 show_sensitivity=True))
    changed_frame = next(frame for frame in frames if frame["sensitivity_case"][0] == "car_1")
    assert changed_frame.filter(pl.col("home_zone_id") == "z1")["gap"].to_list() == [0.0]


def test_configured_model_compares_a_selected_sensitivity_case(tmp_path, monkeypatch):
    case = SensitivityCase(
        case_id="car_1", parameter_name="car.cost", parameter_label="Car cost",
        variation_type="relative", variation_value=-0.2, variation_label="-20%",
    )
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    monkeypatch.setattr("mobility.runtime.scenarios._collect_sensitivity_cases", lambda *args: [None, case])
    factory = _run_factory(tmp_path)

    def build(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for scenario in scenarios:
            run = factory(day_type.value, scenario=scenario.name, sensitivity_case=scenario.sensitivity_case,
                          replication=replication)
            if scenario.sensitivity_case_id == "car_1":
                run._iteration_plan_steps[1] = run._iteration_plan_steps[1].with_columns(
                    pl.when(pl.col("mode") == "car").then(pl.col("n_persons") * 2)
                    .otherwise(pl.col("n_persons")).alias("n_persons")
                )
            runs[scenario.scenario_id] = run
        return SimpleNamespace(runs=runs)

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    reference = ("scenario", "default", "base")
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
    )
    model_batch = batch_for_model(model, {
            "counts": day_trip_outputs.trip_count(by_zone="home_zone", reference=reference, steps=1),
            "groups": day_trip_outputs.demand_group_metric(metric="trip_count", reference=reference, steps=1),
        })
    values = model_batch.compute()
    for name, expected in [("counts", 2.0), ("groups", 1.0)]:
        row = values[name].filter((pl.col("sensitivity_case") == "car_1") & (pl.col("home_zone_id") == "z1"))
        assert row["gap"].to_list() == [expected]


def test_scenario_comparison_reports_paired_relative_gaps_and_seeds(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    request = dict(by_variable="mode", reference=("scenario", "default"))
    pairs = resolve_for_test(results.metrics.travel_distance(per_replication=True, **request))
    summary = resolve_for_test(results.metrics.travel_distance(**request))
    car = pairs.filter(pl.col("mode") == "car").sort("replication")
    assert car["seed"].to_list() == [0, 1]
    assert car["relative_gap"].to_list() == pytest.approx([0.3, 0.15])
    row = summary.filter(pl.col("mode") == "car").row(0, named=True)
    assert row["relative_gap"] == pytest.approx(0.225)
    assert row["n_pairs"] == row["n_relative_pairs"] == 2
    assert row["relative_gap_std"] == pytest.approx(0.10606601717798213)


def test_comparison_rejects_removed_model_and_pair_selection(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    with pytest.raises(ValueError, match="Model references have been removed"):
        results.metrics.trip_count(reference=("model", results, "default", "base"))
    with pytest.raises(TypeError, match="replication_pairs"):
        results.metrics.trip_count(reference=("scenario", "default"), replication_pairs=[(0, 0)])


def test_scenario_comparison_zero_reference_is_undefined(tmp_path):
    factory = _run_factory(tmp_path)

    def run(day_type, *, scenario=None, replication=0):
        name = scenario.name if isinstance(scenario, Scenario) else scenario
        result = factory(day_type, scenario=scenario, replication=replication)
        if name == "default":
            result.frames["plan_steps"] = result.frames["plan_steps"].with_columns(
                pl.when(pl.col("mode") == "car").then(0.0).otherwise(pl.col("distance")).alias("distance")
            )
        return result

    results = _TestResultScope(run=run, day_type="weekday", scenarios=["default", "test"], n_replications=2)
    request = dict(by_variable="mode", reference=("scenario", "default"))
    pairs = resolve_for_test(results.metrics.travel_distance(per_replication=True, **request))
    row = resolve_for_test(results.metrics.travel_distance(**request)).filter(pl.col("mode") == "car").row(0, named=True)
    assert pairs.filter(pl.col("mode") == "car")["relative_gap"].to_list() == [None, None]
    assert row["gap"] > 0
    assert row["relative_gap"] is None and row["relative_gap_std"] is None
    assert row["n_pairs"] == 2 and row["n_relative_pairs"] == 0


@pytest.mark.parametrize("side_by_side", [False, True])
def test_comparison_rejects_unavailable_step_using_execution_metadata(tmp_path, side_by_side):
    results = _results(tmp_path, scenarios=["default", "test"])

    class Coordinator(InMemoryAsset):
        def __init__(self, replication):
            super().__init__({"test_missing_step": replication})
            self.parameters = SimpleNamespace(run=SimpleNamespace(n_steps=2),
                                              outputs=SimpleNamespace(checkpoint_each_step=False))
        def _advance_pooled_run_step(self):
            pass
        def get(self, *, step_consumer=None, requirements=None):
            step_consumer(1, None)
            return SimpleNamespace(current_iteration=1)
        _get = get

    coordinators = {replication: Coordinator(replication) for replication in results.replications}
    for context in results.run_contexts:
        context.run.pooled_run = coordinators[context.replication]
    options = ({"compare_with": Scenario(name="default")} if side_by_side else
               {"reference": ("scenario", "default")})
    request = results.metrics.trip_count(steps=2, **options)
    with pytest.raises(ValueError, match="did not complete required steps.*2"):
        resolve_for_test(request)


def test_paired_relative_summary_excludes_zero_and_keeps_signed_reference(tmp_path):
    factory = _run_factory(tmp_path)

    def run(day_type, *, scenario=None, replication=0):
        name = scenario.name if isinstance(scenario, Scenario) else scenario
        result = factory(day_type, scenario=scenario, replication=replication)
        distance = ([0.0, -4.0] if name == "default" else [5.0, -2.0])[replication]
        result.frames["plan_steps"] = result.frames["plan_steps"].with_columns(
            pl.when(pl.col("mode") == "car").then(distance).otherwise(pl.col("distance")).alias("distance")
        )
        return result

    results = _TestResultScope(run=run, day_type="weekday", scenarios=["default", "test"], n_replications=2)
    request = dict(by_variable="mode", reference=("scenario", "default"))
    pairs = resolve_for_test(results.metrics.travel_distance(per_replication=True, **request)).filter(pl.col("mode") == "car").sort("replication")
    summary = resolve_for_test(results.metrics.travel_distance(**request)).filter(pl.col("mode") == "car").row(0, named=True)
    assert pairs["relative_gap"].to_list() == [None, -0.5]
    assert summary["gap"] == pytest.approx(7.0)
    assert summary["gap_std"] == pytest.approx(2.0 ** 0.5 * 3)
    assert summary["relative_gap"] == -0.5
    assert summary["relative_gap_std"] is None
    assert summary["n_pairs"] == 2 and summary["n_relative_pairs"] == 1


def test_sensitivity_completes_groups_missing_from_either_case():
    case = SensitivityCase(case_id="high", parameter_name="p", parameter_label="P",
                           variation_type="absolute", variation_value=1.0, variation_label="+1")
    analysis = GroupDayTripsSensitivityAnalysis(setup=SimpleNamespace(sensitivity_cases=[None, case]),
                                                scenarios=["default"])
    per_replication = pl.DataFrame({
        "scenario": ["default", "default"], "sensitivity_case": ["base", "high"],
        "day_type": ["weekday", "weekday"], "step": [1, 1], "replication": [0, 0],
        "mode": ["car", "walk"], "trip_count": [4.0, 3.0],
    })
    table = analysis._with_base_gap(per_replication, metric_column="trip_count").sort("mode")
    assert table["mode"].to_list() == ["car", "walk"]
    assert table["gap"].to_list() == [-4.0, 3.0]
    assert table["relative_gap"].to_list() == [-1.0, None]
    assert table["n_pairs"].to_list() == [1, 1]


def test_fixed_external_reference_zero_produces_null_relative_gap(tmp_path):
    results = _results(tmp_path)
    values = pl.DataFrame({"scenario": ["default"], "sensitivity_case": ["base"],
                           "day_type": ["weekday"], "step": [2],
                           "trip_count": [12.0], "trip_count_std": [2.0]})
    reference = pl.DataFrame({"scenario": ["default"], "sensitivity_case": ["base"],
                              "day_type": ["weekday"], "step": [2],
                              "trip_count_reference": [0.0], "reference_source": ["survey"]})
    compared = results.metrics._with_external_reference(
        values, by_variable=None, indicator="trip_count", metric_column="trip_count",
        normalize_by=None, normalize_scope=None, iterations="last", reference_values=reference)
    row = compared.row(0, named=True)
    assert row["gap"] == 12.0
    assert row["relative_gap"] is None
    assert row["gap_std"] == 2.0


def test_removed_comparison_options_fail_during_model_planning(monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],

    )
    model_batch = batch_for_model(model, {"delta": day_trip_outputs.trip_count(reference=("scenario", "default"),
                                                       replication_pairs=[(0, 0)])})
    with pytest.raises(TypeError, match="replication_pairs"):
        model_batch.explain()
    with pytest.raises(TypeError, match="replication_pairs"):
        model_batch.compute()


def test_relative_comparison_map_uses_percentage_colorbar(tmp_path, monkeypatch):
    results = _results(tmp_path, scenarios=["default", "test"])
    request = results.metrics.travel_distance(by_zone="home_zone", reference=("scenario", "default"),
                                              change="relative", output="plot")
    monkeypatch.setattr(results.metrics, "_plot_metric_table", lambda *args, **kwargs: go.Figure())
    figure = request.render(pl.DataFrame({"relative_gap": [0.2], "relative_gap_std": [0.1]}))
    assert figure.layout.coloraxis.colorbar.tickformat == ".0%"


def test_comparison_source_does_not_reuse_unvalidated_metric_cache(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    ordinary = results.metrics.travel_distance(per_replication=True)
    comparison = results.metrics.travel_distance(reference=("scenario", "default"))
    source = next(item for item in comparison.inputs["dependencies"] if isinstance(item, Metric))
    assert source.require_completed_steps
    assert source.inputs_hash != ordinary.inputs_hash
    assert not ordinary.require_completed_steps


def test_comparison_fails_if_cohort_cannot_report_completed_steps(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    for context in results.run_contexts:
        context.run.pooled_run = SimpleNamespace(parameters=SimpleNamespace(run=SimpleNamespace(n_steps=2)))
    request = results.metrics.trip_count(reference=("scenario", "default"), steps=2)
    with pytest.raises(RuntimeError, match="does not support step callbacks"):
        resolve_for_test(request)


def test_comparison_does_not_use_cached_incomplete_replication(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])

    class Coordinator(InMemoryAsset):
        def __init__(self, replication):
            super().__init__({"test_incomplete_cached_lane": replication})
            self.replication = replication
            self.parameters = SimpleNamespace(run=SimpleNamespace(n_steps=2),
                                              outputs=SimpleNamespace(checkpoint_each_step=False))
        def _advance_pooled_run_step(self):
            pass
        def get(self, *, step_consumer=None, requirements=None):
            step_consumer(2 if self.replication == 0 else 1, None)
            return SimpleNamespace(current_iteration=2 if self.replication == 0 else 1)
        _get = get

    coordinators = {replication: Coordinator(replication) for replication in results.replications}
    for context in results.run_contexts:
        context.run.pooled_run = coordinators[context.replication]
    # The ordinary metric allows partial lanes and writes its result to cache.
    resolve_for_test(results.metrics.trip_count(per_replication=True, steps=2))
    comparison = results.metrics.trip_count(reference=("scenario", "default"), steps=2)
    with pytest.raises(ValueError, match="did not complete required steps.*2"):
        resolve_for_test(comparison)


def test_scenario_comparison_cache_distinguishes_selected_scenarios(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test", "third"])
    common = {"reference": ("scenario", "default"), "by_variable": "mode"}
    first = resolve_for_test(results.metrics.travel_distance(scenarios=["test"], **common))
    second = resolve_for_test(results.metrics.travel_distance(scenarios=["third"], **common))
    assert first["scenario"].unique().to_list() == ["test"]
    assert second["scenario"].unique().to_list() == ["third"]


def test_sensitivity_completes_groups_missing_from_both_sides_of_a_replication():
    case = SensitivityCase(case_id="high", parameter_name="p", parameter_label="P",
                           variation_type="absolute", variation_value=1.0, variation_label="+1")
    analysis = GroupDayTripsSensitivityAnalysis(setup=SimpleNamespace(sensitivity_cases=[None, case]),
                                                scenarios=["default"])
    values = pl.DataFrame({
        "scenario": ["default"] * 4, "sensitivity_case": ["base", "high", "base", "high"],
        "day_type": ["weekday"] * 4, "step": [1] * 4, "replication": [0, 0, 1, 1],
        "mode": ["car", "car", "walk", "walk"], "trip_count": [4.0, 6.0, 2.0, 2.0],
    })
    result = analysis._with_base_gap(values, metric_column="trip_count").sort("mode")
    assert result["n_pairs"].to_list() == [2, 2]
    assert result["gap"].to_list() == [1.0, 0.0]
    assert result["relative_gap"].to_list() == [0.5, 0.0]


def test_origin_zone_map_reuses_population_for_reference(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import zone_map

    results = _results(tmp_path, scenarios=["default", "test"], n_replications=1)
    titles = []

    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            titles.append(kwargs["frame_title"])
            return "map"

    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    resolve_for_test(results.metrics.zone_map(metric="trip_count", by_zone="origin_zone", steps=1,
                             inner_zones_only=True, normalize_by="person_count",
                             normalize_scope="zone", reference=("scenario", "default")))
    assert "global change +0.00" in titles[0]


def test_relative_zone_history_plot_formats_axis_as_percentage(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    figure = resolve_for_test(results.metrics.travel_distance(by_zone="home_zone", steps="all", output="plot",
                                             change="relative", reference=("scenario", "default")))
    assert figure.layout.yaxis.tickformat == ".0%"


def test_relative_zone_map_hover_uses_relative_uncertainty_and_count(tmp_path, monkeypatch):
    from mobility.trips.group_day_trips.results import zone_map

    results = _results(tmp_path, scenarios=["default", "test"])
    options = []

    class Maps:
        def __init__(self, *args, **kwargs):
            pass
        def metric(self, values, **kwargs):
            options.append(kwargs)
            return "map"

    monkeypatch.setattr(zone_map, "TransportZoneMaps", Maps)
    resolve_for_test(results.metrics.zone_map(metric="travel_distance", reference=("scenario", "default"),
                             change="relative"))
    assert "relative_gap_std" in options[0]["hover_columns"]
    assert "n_relative_pairs" in options[0]["hover_columns"]
    assert "gap_std" not in options[0]["hover_columns"]
    assert "n_pairs" not in options[0]["hover_columns"]


def test_external_batch_computes_grouped_metrics_together(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    project = tmp_path / "unused_project"
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(project))
    factory = _run_factory(tmp_path / "runs")

    def build_lane(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={
            scenario.scenario_id: factory(day_type.value, scenario=scenario.name, replication=replication)
            for scenario in scenarios
        })

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    source = mobility.outputs.trip_count(model, scenario="default", steps=1, by_variable="mode")
    raw = mobility.outputs.plan_steps(model, scenario="default", steps=1, columns=["mode"])
    batch = mobility.batch(trips=source, raw=raw)
    before = {path.relative_to(tmp_path) for path in tmp_path.rglob("*")}
    assert batch.explain()["outputs"]["trips"]["type"] == "metric"
    assert {path.relative_to(tmp_path) for path in tmp_path.rglob("*")} == before
    result = batch.compute()
    assert result["raw"].collect().columns == ["mode"]
    result["raw"].close()

@pytest.mark.parametrize("uncovered, stay_home", [(False, False), (True, False), (False, True)])
def test_survey_comparison_batch_uses_full_population(tmp_path, monkeypatch, uncovered, stay_home):
    """Keep the model value when the survey cannot cover the full population."""
    import mobility

    for method in ("_prepare_modes", "_prepare_activities", "_prepare_surveys", "_validate_surveys"):
        monkeypatch.setattr(PopulationGroupDayTrips, method, lambda *args: args[-1])
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path / "project"))
    factory = _run_factory(tmp_path / "runs")
    survey_modes = ["car", "public_transport"]
    match_calls = []

    def build_lane(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        reference = run._reference_plan_steps
        reference.frame = reference.frame.with_columns(
            csp=pl.Series(["worker", "retired"]),
            city_category=pl.lit("city"),
            n_cars=pl.Series(["1", "0"]),
            mode=pl.Series(survey_modes),
        )
        reference.population_coverage = pl.DataFrame({
            "home_zone_id": ["z1", "z2"],
            "support": ["exact", "uncovered" if uncovered else "fallback_country"],
            "n_persons": [2.0, 1.0],
        })
        class FakeMatches(InMemoryAsset):
            def __init__(self):
                super().__init__({"uncovered": uncovered})

            def create_and_get_asset(self):
                match_calls.append(1)
                observations = reference.frame.with_columns(
                    survey_name=pl.lit("test-survey"),
                    individual_id=pl.Series([1, 2]), day_id=pl.Series([1, 2]),
                    pondki=pl.lit(1.0),
                )
                groups = reference.population_coverage.with_columns(
                    country=pl.lit("fr"), city_category=pl.lit("city"),
                    csp=pl.Series(["worker", "retired"]), n_cars=pl.Series(["1", "0"]),
                )
                keys = ["country", "city_category", "csp", "n_cars"]
                levels = [("exact", keys, {}), ("fallback_country", keys, {})]
                return observations, groups, levels

        reference.matches = FakeMatches()
        reference.full_population_matches = lambda: reference.matches
        if stay_home:
            for step, frame in run._iteration_plan_steps.items():
                run._iteration_plan_steps[step] = frame.with_columns(pl.lit(0).alias("activity_seq_id"))
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    modes = [
        SimpleNamespace(inputs={"parameters": SimpleNamespace(name=name)})
        for name in ("car", "walk")
    ]
    model = PopulationGroupDayTrips(population=object(), modes=modes, activities=[], surveys=[])
    monkeypatch.setattr(model._coordinator, "bind_inputs", lambda: ())
    with pytest.raises(ValueError, match="without the old reference"):
        mobility.outputs.trip_count(model, compare_with="survey", reference="external")
    batch = mobility.batch(
        count=mobility.outputs.trip_count(model, compare_with="survey", normalize_by="person_count"),
        shares=mobility.outputs.trip_count(model, compare_with="survey", by_variable="mode",
                                          normalize_by="metric_total"),
        distance=mobility.outputs.travel_distance(model, compare_with="survey"),
        time=mobility.outputs.travel_time(model, compare_with="survey"),
        share_plot=mobility.outputs.trip_count(model, compare_with="survey", by_variable="mode",
                                               normalize_by="metric_total", output="plot"),
        share_markdown=mobility.outputs.trip_count(model, compare_with="survey", by_variable="mode",
                                                   normalize_by="metric_total", output="markdown"),

        fit=mobility.outputs.fit_summary({
            "rate": mobility.outputs.trip_count(model, compare_with="survey", normalize_by="person_count"),
            "shares": mobility.outputs.trip_count(model, compare_with="survey", by_variable="mode", normalize_by="metric_total"),
        }),
    )
    before = {path.relative_to(tmp_path) for path in tmp_path.rglob("*")}
    assert batch.explain()["outputs"]["count"]["reference_sources"][0]["name"] == "test-survey"
    assert {path.relative_to(tmp_path) for path in tmp_path.rglob("*")} == before
    result = batch.compute()
    assert len(match_calls) == 1
    fit_rate = result["fit"].filter(pl.col("component") == "rate").row(0, named=True)
    assert fit_rate["source_role"] == "input"
    assert fit_rate["coverage"] == pytest.approx(2 / 3 if uncovered else 1.0)
    assert fit_rate["available"] is (not uncovered)
    assert fit_rate["reference_status"] == ("population_uncovered" if uncovered else "available")
    assert fit_rate["reference_sources"][0]["name"] == "test-survey"
    fit_share = result["fit"].filter((pl.col("component") == "shares") & (pl.col("mode") == ("car" if uncovered else "public_transport"))).row(0, named=True)
    assert fit_share["difference_unit"] == "percentage points"
    assert fit_share["available"] is (not uncovered and not stay_home)
    rate = result["count"].row(0, named=True)
    assert rate["trip_count_per_person"] == pytest.approx(0.0 if stay_home else 1.0)
    assert rate["reference_status"] == ("population_uncovered" if uncovered else "available")
    figure = result["share_plot"]
    assert list(figure.data[0].y) == result["shares"]["trip_count_share"].to_list()
    assert list(figure.data[1].y) == result["shares"]["trip_count_share_reference"].to_list()
    assert figure.layout.yaxis.tickformat == ".0%"
    assert "gap_pp" in result["share_markdown"]
    assert "immobility_unavailable" not in result["share_markdown"] or uncovered
    shares = result["shares"].filter(pl.col("mode") == ("car" if uncovered else "public_transport")).row(0, named=True)
    if not uncovered:
        assert not shares["model_mode_configured"]
    assert "relative_gap" not in shares
    if uncovered:
        assert rate["trip_count_per_person_reference"] is None
        assert rate["gap"] is None
        assert shares["gap_pp"] is None
    else:
        assert rate["trip_count_per_person_reference"] == pytest.approx(2.5 / 3)
        assert rate["reference_uses_immobility_estimate"]
        assert rate["relative_gap"] == pytest.approx(-1.0 if stay_home else 0.2)
        assert result["distance"]["travel_distance_reference"].item() == pytest.approx(16.4)
        assert result["time"]["travel_time_reference"].item() == pytest.approx(2.5)
        if stay_home:
            assert shares["gap_pp"] is None
        else:
            assert shares["gap_pp"] == pytest.approx(-36.0)


def test_batch_preview_explains_unknown_simulation_requirements(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_lane(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={
            item.scenario_id: factory(day_type.value, scenario=item.name, replication=replication)
            for item in scenarios
        })

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    unknown = InMemoryAsset({"name": "unknown dependency"})
    request = Metric(name="unknown_requirement", results=model._planner, dependencies=[unknown],
                     query={}, compute=lambda: pl.DataFrame(), requires_simulation=True)
    monkeypatch.setattr(model._metric_builder, "trip_count", lambda **kwargs: request)
    preview = mobility.batch(value=mobility.outputs.trip_count(model)).explain()
    plan = preview["simulation_plans"][0]
    assert "requirements are unknown" in plan["lanes"][0]["computations"][0]
    assert plan["lanes"][0]["simulation_steps"] == plan["lanes"][0]["configured_steps"]


def test_batch_plans_hidden_simulation_dependency_of_an_asset(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_lane(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={
            item.scenario_id: factory(day_type.value, scenario=item.name, replication=replication)
            for item in scenarios
        })

    class CountRows(InMemoryAsset):
        def create_and_get_asset(self):
            return resolve_for_test(self.inputs["metric"]).height

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    metric = model._metric_builder.trip_count(steps=1, scenarios="default")
    wrapped = mobility.batch(metric=mobility.outputs.asset(metric))
    assert wrapped.explain()["simulation_plans"]
    batch = mobility.batch(count=mobility.outputs.asset(CountRows({"metric": metric})))
    preview = batch.explain()
    assert preview["simulation_plans"]
    assert "unreturned asset dependency" in preview["simulation_plans"][0]["outputs"]
    monkeypatch.setattr(model._planner, "_explain_requests",
                        lambda *args, **kwargs: pytest.fail("compute should not format a preview"))
    assert batch.compute()["count"] > 0


def test_batch_preview_defers_assets_needed_to_construct_a_cohort(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    source = _FakeLazyFrameAsset(base_folder=tmp_path, name="deferred_source", frame=pl.DataFrame({"x": [1]}))
    builds = []
    original_build = source.create_and_get_asset

    def record_build():
        builds.append(True)
        return original_build()

    def build_lane(setup, parameters, day_type, scenarios, replication):
        resolve_for_test(source)
        return SimpleNamespace(runs={
            item.scenario_id: factory(day_type.value, scenario=item.name, replication=replication)
            for item in scenarios
        })

    monkeypatch.setattr(source, "create_and_get_asset", record_build)
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    batch = mobility.batch(trips=mobility.outputs.trip_count(model, steps=1))
    preview = batch.explain()
    assert "must be resolved" in preview["fallback_reason"]
    assert preview["simulation_plans"][0]["lanes"][0]["cohort"][0]["scenario"] == "default"
    assert preview["run_count"] == 1
    assert preview["lanes"] == preview["simulation_plans"][0]["lanes"]
    assert builds == []
    assert model._coordinator.pools == {}
    assert batch.compute()["trips"].height > 0
    assert builds == [True]


def test_batch_binds_additional_model_outputs(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_lane(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={
            item.scenario_id: factory(day_type.value, scenario=item.name, replication=replication)
            for item in scenarios
        })

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    monkeypatch.setattr(_FakeRun, "parameters_dataframe",
                        lambda self, recursive=True: pd.DataFrame({"parameter": ["test"], "value": [1]}),
                        raising=False)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    batch = mobility.batch(
        distance=mobility.outputs.travel_distance(model, by_variable="mode", steps=1),
        parameters=mobility.outputs.parameters(model),
        groups=mobility.outputs.demand_groups(model),
    )
    result = batch.compute()
    assert result["distance"].height > 0
    assert list(result["parameters"]["scenario"]) == ["default"]
    assert result["groups"].collect().height > 0
    result["groups"].close()

@pytest.mark.parametrize("metric", ["trip_count", "travel_distance", "travel_time"])
def test_side_by_side_scenario_comparison_includes_reference(tmp_path, metric):
    results = _results(tmp_path, scenarios=["default", "test"])
    values = resolve_for_test(getattr(results.metrics, metric)(
        by_variable="mode", compare_with=Scenario(name="default"),
    ))
    assert set(values["scenario"]) == {"default", "test"}
    reference = values.filter(pl.col("scenario") == "default")
    assert reference["gap"].to_list() == [0.0] * reference.height
    assert reference["n_pairs"].to_list() == [2] * reference.height
    if metric == "travel_distance":
        row = values.filter((pl.col("scenario") == "test") & (pl.col("mode") == "car")).row(0, named=True)
        assert row["relative_gap"] == pytest.approx(row["gap"] / row["travel_distance_reference"])
        assert row["relative_gap"] != pytest.approx(0.225)


def test_side_by_side_zero_reference_and_undefined_share(tmp_path):
    factory = _run_factory(tmp_path)

    def run(day_type, *, scenario=None, replication=0):
        name = scenario.name if isinstance(scenario, Scenario) else scenario
        result = factory(day_type, scenario=scenario, replication=replication)
        if name == "default":
            result.frames["plan_steps"] = result.frames["plan_steps"].filter(pl.col("mode") != "car")
            result._iteration_plan_steps[2] = result._iteration_plan_steps[2].filter(pl.col("mode") != "car")
        return result

    results = _TestResultScope(run=run, day_type="weekday", scenarios=["default", "test"], n_replications=2)
    result = resolve_for_test(results.metrics.trip_count(
        by_variable="mode", scenarios="test", compare_with=Scenario(name="default"),
    ))
    row = result.filter(pl.col("mode") == "car").row(0, named=True)
    assert row["trip_count_reference"] == 0
    assert row["n_pairs"] == 2
    assert row["relative_gap"] is None


def test_side_by_side_rejects_mixed_and_unsupported_options(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    with pytest.raises(ValueError, match="either reference or compare_with"):
        results.metrics.trip_count(reference=("scenario", "default"), compare_with=Scenario(name="default"))
    with pytest.raises(ValueError, match="summary tables"):
        results.metrics.trip_count(compare_with=Scenario(name="default"), per_replication=True)
    with pytest.raises(ValueError, match="enabled scenario"):
        results.metrics.trip_count(compare_with=Scenario(name="missing"))


def test_side_by_side_share_changes_use_percentage_points(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    values = resolve_for_test(results.metrics.trip_count(
        by_variable="mode", scenarios="test", normalize_by="metric_total",
        compare_with=Scenario(name="default"),
    ))
    assert "relative_gap" not in values.columns
    assert "gap" not in values.columns
    for row in values.iter_rows(named=True):
        assert row["gap_pp"] == pytest.approx(
            100 * (row["trip_count_share"] - row["trip_count_share_reference"])
        )


@pytest.mark.parametrize("all_zero", [False, True])
def test_side_by_side_excludes_undefined_share_from_both_means(tmp_path, all_zero):
    factory = _run_factory(tmp_path)

    def run(day_type, *, scenario=None, replication=0):
        name = scenario.name if isinstance(scenario, Scenario) else scenario
        result = factory(day_type, scenario=scenario, replication=replication)
        if name == "default" and (replication == 0 or all_zero):
            result._iteration_plan_steps[2] = result._iteration_plan_steps[2].with_columns(
                pl.lit(0).alias("activity_seq_id")
            )
        return result

    results = _TestResultScope(run=run, day_type="weekday", scenarios=["default", "test"], n_replications=2)
    row = resolve_for_test(results.metrics.trip_count(
        by_variable="mode", scenarios="test", normalize_by="metric_total", normalize_scope="study_area",
        compare_with=Scenario(name="default"),
    )).filter(pl.col("mode") == "car").row(0, named=True)
    assert row["n_pairs"] == (0 if all_zero else 1)
    if all_zero:
        assert row["trip_count_share"] is None
        assert row["trip_count_share_reference"] is None
    assert row["gap_std_pp"] is None


def test_public_scenario_comparison_warning_and_binding(tmp_path):
    import warnings
    from mobility import outputs

    results = _results(tmp_path, scenarios=["default", "test"])
    model = SimpleNamespace(
        scenarios=results.scenarios, _planner=results,
        _validate_model_scope=lambda: None,
    )
    for factory in (outputs.trip_count, outputs.travel_time, outputs.travel_distance):
        with pytest.warns(FutureWarning, match="compare_with=Scenario"):
            factory(model, reference=("scenario", "default")).bind()
        with pytest.warns(FutureWarning, match="percentage points"):
            factory(model, reference=("scenario", "default"), by_variable="mode",
                    normalize_by="metric_total", normalize_scope="study_area").bind()
        with pytest.warns(FutureWarning, match="Use scenarios="):
            _, metric, _ = factory(model, scenario="test", compare_with=Scenario(name="default")).bind()
        assert resolve_for_test(metric).height == 1
        with pytest.raises(ValueError, match="Use scenarios= alone"):
            factory(model, scenario="test", scenarios=None)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            factory(model, reference=("scenario", "default"), per_replication=True).bind()
        assert not any(isinstance(item.message, FutureWarning) for item in caught)


def test_public_batch_resolves_side_by_side_comparison(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={
            item.scenario_id: factory(day_type.value, scenario=item.name, replication=replication)
            for item in scenarios
        })

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    model = PopulationGroupDayTrips(
        population=object(), modes=[], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test"), Scenario(name="alternative")],
    )
    results = batch_for_model(model, {
        "comparison": day_trip_outputs.travel_distance(
            scenarios=["test", "alternative"], by_variable="mode", compare_with=Scenario(name="default"),
        ),
        "steps": day_trip_outputs.plan_steps(scenarios=["test", "alternative"]),
    }).compute()
    assert set(results["comparison"]["scenario"]) == {"test", "alternative"}
    assert "relative_gap" in results["comparison"].columns
    with results["steps"] as steps:
        assert set(steps.collect()["scenario"]) == {"test", "alternative"}


def test_french_workplace_output_runs_after_final_plan_table(tmp_path, monkeypatch):
    import mobility
    from mobility.activities.work import estimated_workplaces

    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_lane(setup, parameters, day_type, scenarios, replication):
        runs = {}
        for item in scenarios:
            run = factory(day_type.value, scenario=item.name, replication=replication)
            run.frames["plan_steps"] = run.frames["plan_steps"].with_columns(
                pl.lit(0).alias("demand_subgroup_id"), pl.lit(1).alias("time_seq_id"),
                pl.lit(1).alias("dest_seq_id"), pl.lit(1).alias("mode_seq_id"),
                pl.lit(1).alias("seq_step_index"), (pl.col("duration_per_pers") * pl.col("n_persons")).alias("duration"),
                pl.lit("z1").alias("to"),
            )
            runs[item.scenario_id] = run
        return SimpleNamespace(runs=runs)

    class Fixture(InMemoryAsset):
        def __init__(self, value, name):
            self.data = value
            super().__init__({"name": name})
        def create_and_get_asset(self):
            return self.data

    reference = {"pairs": pd.DataFrame({"home": ["fr-87085"], "workplace": ["fr-87085"], "reference_people": [400.]}),
                 "coverage": pd.DataFrame({"home": ["fr-87085"], "reference_people": [600.], "unresolved_people": [0.]})}
    class Reference(Fixture):
        def __init__(self, homes):
            self.home_communes = tuple(homes)
            super().__init__(reference, "workplace reference")
    monkeypatch.setattr(estimated_workplaces, "FrenchUsualWorkplaces", Reference)
    monkeypatch.setattr(estimated_workplaces, "FrenchWorkOpportunities", lambda: Fixture((None, pd.DataFrame({"active_pop": [600.]}, index=["fr-87085"])), "employment"))
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    zones = _FakeTransportZones(base_folder=tmp_path)
    zones.frame["local_admin_unit_id"] = "fr-87085"
    zones.frame["weight"] = [0.5, 0.5]
    model = PopulationGroupDayTrips(population=SimpleNamespace(transport_zones=zones), modes=[], activities=[], surveys=[])
    with monkeypatch.context() as planning:
        planning.setattr(zones, "_get", lambda: pytest.fail("preview must not resolve zones"))
        mobility.batch(workplaces=mobility.outputs.usual_workplace_comparison(model)).explain()
    output = mobility.outputs.usual_workplace_comparison(model, home_local_admin_unit_ids=["fr-87085"])
    other = mobility.outputs.usual_workplace_comparison(model, home_local_admin_unit_ids=["fr-87085"])
    results = mobility.batch(workplaces=output, same_workplaces=other, plans=mobility.outputs.plan_steps(model)).compute()
    assert "demand_group_id" not in results["plans"].collect().columns
    results["plans"].close()
    result = results["workplaces"]
    assert results["same_workplaces"]["pairs"].iloc[0]["model_people"] == 600
    assert result["pairs"].iloc[0]["model_people"] == 600


def test_live_metric_builders_declare_tables_and_final_requirements(tmp_path):
    """Live metrics declare the tables and keep their early/final run behavior."""
    results = _results(tmp_path)
    builders = (
        results.metrics.immobility,
        results.metrics.trip_count_by_demand_group,
        results.metrics.activity_duration_distribution,
        results.metrics.activity_time_series,
        results.metrics.opportunity_occupation,
    )
    for build in builders:
        for selector, expected_final in ((1, False), ("last", True)):
            metric = build(steps=selector)
            demand = metric.simulation_demand
            assert demand is not None
            assert demand.steps == ((1,) if selector == 1 else (2,))
            assert "plan_steps" in demand.artifacts
            assert SimulationRunner._final_requirements([metric], 2) == (expected_final, False)


def test_immobility_survey_comparison_public_batch(tmp_path, monkeypatch):
    """The public comparison uses country and CSP rates without resolving on preview."""
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[_FakeSurvey()])
    model_batch = batch_for_model(model, {"comparison": day_trip_outputs.immobility(compare_with="survey")})
    original_survey_read = _FakeSurvey.create_and_get_asset
    def reject_survey_read(self):
        raise AssertionError("Preview must not read survey data")
    monkeypatch.setattr(_FakeSurvey, "create_and_get_asset", reject_survey_read)
    model_batch.explain()
    monkeypatch.setattr(_FakeSurvey, "create_and_get_asset", original_survey_read)
    values = model_batch.compute()["comparison"].sort("csp")
    assert values["p_immobility_reference"].to_list() == pytest.approx([0.1, 0.2])
    assert values["gap_pp"].to_list() == pytest.approx([-10.0, -20.0])
    assert values["reference_status"].to_list() == ["available", "available"]
    assert values["reference_sources"].to_list() == [[
        {"name": "test-survey", "country": "fr", "period": None, "role": "input"}
    ]] * 2
    with pytest.raises(ValueError, match="summary tables"):
        model._planner._metric_builder.immobility(compare_with="survey", output="plot")
    with pytest.raises(ValueError, match="either reference or compare_with"):
        model._planner._metric_builder.immobility(compare_with="survey", reference="external")


def test_immobility_survey_comparison_missing_rates_are_null(tmp_path):
    """A country/CSP without a survey estimate must not look like a zero rate."""
    results = _results(tmp_path)
    results.surveys.clear()
    values = resolve_for_test(results.metrics.immobility(compare_with="survey"))
    assert values["p_immobility_reference"].null_count() == values.height
    assert values["gap_pp"].null_count() == values.height
    assert set(values["reference_status"]) == {"immobility_unavailable"}


def test_immobility_survey_reference_selects_day_and_rejects_invalid_rate():
    from mobility.trips.group_day_trips.results.assets.final_state_metrics import SurveyImmobilityReference

    survey = _FakeSurvey()
    weekend = SurveyImmobilityReference(surveys=[survey], is_weekday=False, allow_missing=True)
    assert resolve_for_test(weekend).sort("csp")["p_immobility_ref"].to_list() == pytest.approx([0.2, 0.3])
    class InvalidSurvey(_FakeSurvey):
        def create_and_get_asset(self):
            return {"p_immobility": pd.DataFrame(
                {"immobility_weekday": [1.5]}, index=pd.Index(["worker"], name="csp")
            )}
    invalid = SurveyImmobilityReference(surveys=[InvalidSurvey()], is_weekday=True, allow_missing=True)
    assert resolve_for_test(invalid)["p_immobility_ref"].null_count() == 1


def test_scenario_comparison_formats_use_the_same_table(tmp_path):
    results = _results(tmp_path, scenarios=["default", "test"])
    options = dict(by_variable="mode", scenarios="test", normalize_by="metric_total",
                   compare_with=Scenario(name="default"))
    table = resolve_for_test(results.metrics.trip_count(**options))
    plotted = results.metrics.trip_count(**options, output="plot")
    figure = plotted.render(resolve_for_test(plotted.metric))
    assert list(figure.data[0].y) == table["trip_count_share"].to_list()
    assert list(figure.data[1].y) == table["trip_count_share_reference"].to_list()
    assert figure.layout.yaxis.tickformat == ".0%"
    markdown = results.metrics.trip_count(**options, output="markdown")
    text = markdown.render(resolve_for_test(markdown.metric))
    assert "gap_pp" in text and "scenario:default" in text
    for gap in table["gap_pp"].to_list():
        assert str(gap) in text
    with pytest.raises(ValueError, match="one step"):
        results.metrics.trip_count(**options, output="plot", steps="all")
    with pytest.raises(ValueError, match="no zone grouping"):
        results.metrics.trip_count(**options, output="plot", by_zone="home_zone")


def test_comparison_formats_preserve_missing_values():
    from mobility.trips.group_day_trips.results.comparison_formats import comparison_markdown, comparison_plot
    values = pl.DataFrame({"scenario": ["test"], "sensitivity_case": ["base"],
                           "day_type": ["weekday"], "step": [2], "mode": ["car"],
                           "trip_count_share": [0.4], "trip_count_share_reference": [None],
                           "gap_pp": [None], "reference_status": ["immobility_unavailable"]})
    figure = comparison_plot(values, metric="trip_count_share", dimension="mode", reference="Survey",
                             normalize_by="metric_total", width=760, height=460)
    assert list(figure.data[1].y) == [None]
    text = comparison_markdown(values)
    assert "\u2014" in text and "immobility_unavailable" in text

def test_fit_summary_shares_named_comparisons_in_one_batch(tmp_path, monkeypatch):
    import mobility

    for method in ("_prepare_modes", "_prepare_activities", "_prepare_surveys", "_validate_surveys"):
        monkeypatch.setattr(PopulationGroupDayTrips, method, lambda *args: args[-1])
    factory = _run_factory(tmp_path)
    def build(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={item.scenario_id: factory(day_type.value, scenario=item.name, replication=replication)
                                     for item in scenarios})
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[],
                                    scenarios=[Scenario(name="default"), Scenario(name="test")])
    comparisons = {
        "distance": mobility.outputs.travel_distance(model, scenarios=["test"], by_variable="mode", compare_with=Scenario(name="default")),
        "trips": mobility.outputs.trip_count(model, scenarios=["test"], by_variable="mode", compare_with=Scenario(name="default")),
    }
    batch = mobility.batch(fit=mobility.outputs.fit_summary(comparisons))
    before = {path.relative_to(tmp_path) for path in tmp_path.rglob("*")}
    batch.explain()
    assert {path.relative_to(tmp_path) for path in tmp_path.rglob("*")} == before
    result = batch.compute()["fit"]
    assert set(result["component"]) == {"distance", "trips"}
    assert set(result["source_role"]) == {"scenario_baseline"}
    assert set(result["scenario"]) == {"test"}
    assert result["available"].all()
    assert result["coverage"].null_count() == result.height
    assert set(result["value_unit"]) == {"person-km", "represented trips"}


def test_fit_summary_rejects_ambiguous_inputs():
    import mobility
    model = object()
    with pytest.raises(ValueError, match="compare_with"):
        mobility.outputs.fit_summary({"trips": mobility.outputs.trip_count(model)})
    with pytest.raises(ValueError, match="same model"):
        mobility.outputs.fit_summary({
            "one": mobility.outputs.trip_count(model, compare_with=Scenario(name="base")),
            "two": mobility.outputs.trip_count(object(), compare_with=Scenario(name="base")),
        })


def test_activity_duration_survey_comparison_public_batch(tmp_path, monkeypatch):
    import mobility
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_modes", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_activities", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_prepare_surveys", lambda *args: args[-1])
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: args[-1])
    monkeypatch.setattr(_FakeLazyFrameAsset, "full_population_reference", lambda self: self, raising=False)
    monkeypatch.setattr(_FakeLazyFrameAsset, "population_coverage", property(lambda self: pl.DataFrame({
        "home_zone_id": ["z1", "z2"], "support": ["exact", "fallback"], "n_persons": [2., 1.],
    })), raising=False)
    factory = _run_factory(tmp_path)

    def build_pooled_run(setup, parameters, day_type, scenarios, replication):
        run = factory(day_type.value, scenario=scenarios[0].name, replication=replication)
        return SimpleNamespace(runs={scenarios[0].scenario_id: run})

    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_pooled_run)
    model = PopulationGroupDayTrips(population=object(), modes=[], activities=[], surveys=[])
    batch = batch_for_model(model, {
        "duration": day_trip_outputs.activity_duration_distribution(compare_with="survey", bin_width_minutes=60),
    })
    original = _FakeLazyFrameAsset.create_and_get_asset
    monkeypatch.setattr(_FakeLazyFrameAsset, "create_and_get_asset", lambda self: pytest.fail("preview read data"))
    batch.explain()
    monkeypatch.setattr(_FakeLazyFrameAsset, "create_and_get_asset", original)
    result = batch.compute()["duration"]
    assert {"probability", "probability_reference", "gap_pp", "reference_status", "reference_sources"} <= set(result.columns)
    available = result.filter(pl.col("reference_status") == "available")
    assert available.height > 0
    assert available["gap_pp"].to_list() == pytest.approx(
        (100 * (available["probability"] - available["probability_reference"])).to_list()
    )
    with pytest.raises(ValueError, match="summary tables"):
        model._planner._metric_builder.activity_duration_distribution(compare_with="survey", output="plot")
    with pytest.raises(ValueError, match="without the old reference"):
        mobility.outputs.activity_duration_distribution(model, compare_with="survey", reference="external")


def test_fit_summary_rejects_new_comparison_views_and_other_metrics():
    import mobility
    model = object()
    for output in ("plot", "markdown"):
        with pytest.raises(ValueError, match="summary table"):
            mobility.outputs.fit_summary({"trips": mobility.outputs.trip_count(
                model, compare_with="survey", output=output,
            )})
    for output in (mobility.outputs.immobility, mobility.outputs.activity_duration_distribution):
        with pytest.raises(ValueError, match="trip count, distance or time"):
            mobility.outputs.fit_summary({"other": output(model, compare_with="survey")})


def test_comparison_plot_rejects_multiple_sensitivity_cases_during_planning(tmp_path, monkeypatch):
    import mobility
    from mobility.transport.modes.core.transport_mode import TransportMode

    for method in ("_prepare_modes", "_prepare_activities", "_prepare_surveys", "_validate_surveys"):
        monkeypatch.setattr(PopulationGroupDayTrips, method, lambda *args: args[-1])
    cost = PathGeneralizedCost(
        InMemoryAsset({}), GeneralizedCostParameters(
            cost_constant=SensitivityValue.relative(3.0, [-0.2, 0.2]),
        ), "car",
    )
    mode = TransportMode(name="car", travel_costs=cost.inputs["travel_costs"],
                         generalized_cost=cost, ghg_intensity=0.0)
    factory = _run_factory(tmp_path)
    def build_lane(setup, parameters, day_type, scenarios, replication):
        return SimpleNamespace(runs={
            scenario.scenario_id: factory(day_type.value, scenario=scenario.name,
                                          sensitivity_case=scenario.sensitivity_case, replication=replication)
            for scenario in scenarios
        })
    monkeypatch.setattr(group_day_trips, "_build_pooled_run", build_lane)
    model = PopulationGroupDayTrips(population=object(), modes=[mode], activities=[], surveys=[],
                                    scenarios=[Scenario(name="default"), Scenario(name="test")])
    for reference in ("survey", Scenario(name="default")):
        batch = mobility.batch(plot=mobility.outputs.trip_count(
            model, scenarios="test", by_variable="mode", compare_with=reference, output="plot",
        ))
        for action in (batch.explain, batch.compute):
            with pytest.raises(ValueError, match="one sensitivity case.*output='table'"):
                action()
