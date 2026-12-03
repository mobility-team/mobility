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
from mobility.trips.group_day_trips.results import GroupDayTripsResults as _Results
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
from mobility.group_day_trips import outputs as day_trip_outputs


def GroupDayTripsResults(**kwargs):
    """Build result fixtures from selected members, as a configured model does."""
    from mobility.runtime.scenarios import expand_scenarios
    scenarios = kwargs.pop("scenarios", None)
    names = ["default"] if scenarios is None else [scenarios] if isinstance(scenarios, str) else scenarios
    if not isinstance(names, (list, tuple)) or not all(isinstance(item, (str, Scenario)) for item in names):
        raise TypeError("GroupDayTripsResults.scenarios should only contain scenario names")
    if not names:
        raise ValueError("GroupDayTripsResults needs at least one scenario")
    name_values = [item.name if isinstance(item, Scenario) else item for item in names]
    if len(set(name_values)) != len(name_values):
        raise ValueError("GroupDayTripsResults.scenarios should not contain duplicate names")
    definitions = kwargs.pop("scenario_definitions", None)
    if definitions is not None and set(name_values) - set(definitions):
        raise ValueError("Missing scenarios")
    definitions = definitions or {}
    declarations = [item if isinstance(item, Scenario) else definitions.get(item, Scenario(name=item)) for item in names]
    cases = kwargs.pop("sensitivity_cases", None)
    cases = [None] if cases is None else cases
    if not cases:
        raise ValueError("GroupDayTripsResults needs at least one sensitivity case")
    members = expand_scenarios(declarations, cases)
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
        self._iteration_plan_steps = iteration_plan_steps or {}
        self._iteration_costs = iteration_costs or {}
        self.parameters = SimpleNamespace(
            run=SimpleNamespace(n_steps=max(self._iteration_plan_steps, default=1))
        )
        self.coordinated_run_key = 0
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
        )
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
    return GroupDayTripsResults(
        run=_run_factory(tmp_path),
        day_type="weekday",
        scenarios=scenarios,
        n_replications=n_replications,
        replication=replication,
    )


def _titled_results(tmp_path: Path):
    return GroupDayTripsResults(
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
    values = results.metrics.travel_distance(
        modes=["car"], reference=("scenario", "default"),
    ).get()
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
    metric = results.metrics.trip_count(modes=["car"], by_variable="mode" if grouped else None).get()
    assert metric["trip_count"].to_list() == [1.0]
    assert metric["n_replications"].to_list() == [2]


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
    table = results.metrics.travel_distance(
        by_variable="mode", normalize_by="metric_total", normalize_scope="study_area"
    ).get()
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
    results = GroupDayTripsResults(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default"], n_replications=2,
    )
    assert results.scenarios == ["default"]
    assert results.day_type == "weekday"
    assert results.replications == [0, 1]


def test_results_rejects_empty_and_duplicate_scenarios(tmp_path, monkeypatch):
    """Check that scenario selection fails before any run is built."""

    with pytest.raises(ValueError, match="at least one scenario"):
        GroupDayTripsResults(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios=[],
            n_replications=2,
        )

    with pytest.raises(ValueError, match="duplicate"):
        GroupDayTripsResults(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios=["default", "default"],
            n_replications=2,
        )


def test_results_rejects_scenarios_missing_from_manifest(tmp_path, monkeypatch):
    """Check that direct result objects still use the scenario manifest."""

    with pytest.raises(ValueError, match="Missing scenarios"):
        GroupDayTripsResults(
            run=_run_factory(tmp_path),
            day_type="weekday",
            scenarios=["unknown"],
            n_replications=2,
            scenario_definitions={"default": Scenario(name="default")},
        )


def test_results_object_no_longer_accepts_iterations(tmp_path, monkeypatch):
    """Check iteration selection belongs to tables and metrics."""

    with pytest.raises(TypeError, match="unexpected keyword"):
        GroupDayTripsResults(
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
        results=lambda day_type, scenarios, sensitivity_cases: GroupDayTripsResults(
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

    selected = results.tables.plan_steps(columns=["step", "mode"]).get().collect()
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
    assert plan_step_builds == [("default-base-weekday-0", None)]


def test_configured_outputs_run_as_one_joint_batch(tmp_path, monkeypatch):
    """The configured model plans a metric, raw table and plot together."""
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda *args: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda *args: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_select_surveys", lambda self, population, surveys: surveys)
    lane_calls = []
    factory = _run_factory(tmp_path)

    def build_lane(setup, parameters, day_type, scenarios, replication):
        lane_calls.append([(scenario.name, scenario.sensitivity_case_id) for scenario in scenarios])
        runs = {
            scenario.scenario_id: factory(
                day_type.value, scenario=scenario.name, sensitivity_case=scenario.sensitivity_case, replication=replication,
            )
            for scenario in scenarios
        }
        return SimpleNamespace(runs=runs)

    monkeypatch.setattr(group_day_trips, "_build_cohort_lane", build_lane)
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
        outputs={
            "counts": day_trip_outputs.trip_count(by_variable="mode"),
            "self": day_trip_outputs.trip_count(by_variable="mode"),
            "steps": day_trip_outputs.plan_steps(),
            "plot": day_trip_outputs.trip_count(by_variable="mode", output="plot"),
            "parameters": day_trip_outputs.parameters(),
        },
    )
    assert not hasattr(model, "get_all")
    assert not hasattr(model, "metrics")
    assert not hasattr(model, "tables")
    plan = model.explain()
    assert plan["outputs"]["plot"]["type"] == "plot"
    assert "self" in plan["outputs"]
    assert plan["cohort_member_count"] == 2
    assert lane_calls == [[("default", "base"), ("test", "base")]]
    model.modes.append(InMemoryAsset({"name": "changed"}))
    with pytest.raises(ValueError, match="simulation scope has changed"):
        model.get()
    model.modes.pop()
    values = model.get()
    assert set(values["counts"]["scenario"]) == {"default", "test"}
    assert_frame_equal(values["self"], values["counts"])
    assert values["steps"].collect().height == 4
    assert len(values["plot"].data) == 2
    assert set(values["parameters"]["scenario"]) == {"default", "test"}
    assert len(lane_calls) == 1
    values["steps"].close()
    assert model.parameters is parameters
    parameters.run.n_steps += 1
    with pytest.raises(ValueError, match="simulation scope has changed"):
        model.explain()


def test_configured_outputs_detect_unnamed_sensitivity_in_joint_cohort(tmp_path, monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda *args: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda *args: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda *args: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_select_surveys", lambda self, population, surveys: surveys)
    cost = PathGeneralizedCost(
        InMemoryAsset({}), GeneralizedCostParameters(
            cost_constant=SensitivityValue.relative(3.0, [-0.2, 0.2]),
        ), "car",
    )
    mode = InMemoryAsset({"generalized_cost": cost})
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

    monkeypatch.setattr(group_day_trips, "_build_cohort_lane", build_lane)
    model = PopulationGroupDayTrips(
        population=object(), modes=[mode], activities=[], surveys=[],
        scenarios=[Scenario(name="default"), Scenario(name="test")],
        outputs={"trips": day_trip_outputs.trip_count(by_variable="mode")},
    )
    plan = model.explain()
    assert plan["cohort_member_count"] == 6
    assert plan["sensitivity_cases"][1]["label"] == "Car · cost constant"
    values = model.get()["trips"]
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
    with pytest.raises(ValueError, match="different GroupDayTripsResults"):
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
    table = request.get()
    assert table.collect().columns == ["step", "mode", "cost"]
    assert not list((tmp_path / "group_day_trips" / "metrics").glob("*travel_costs*"))
    table.close()
    alias = results.metrics.travel_costs(steps=1).get()
    assert alias.collect().height == 2
    alias.close()


def test_result_tables_can_include_multiple_scenarios(tmp_path, monkeypatch):
    """Check that one result set can concatenate several scenarios."""
    results = _results(tmp_path, scenarios=["default", "test"])

    plan_steps = results.tables.plan_steps().get().collect()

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
        results.tables.plan_steps(steps=[1, 2])
        .get()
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
        "immobility": results.metrics.immobility(steps="all"),
        "survey_immobility": results.metrics.immobility(reference="external"),
        "durations": results.metrics.activity_duration_distribution(steps="all"),
        "survey_durations": results.metrics.activity_duration_distribution(reference="external"),
        "activity_time": results.metrics.activity_time_series(steps="all", interval_minutes=60),
        "survey_activity_time": results.metrics.activity_time_series(reference="external", interval_minutes=60),
        "occupation": results.metrics.opportunity_occupation(
            steps="all", inner_zone_residents_only=False,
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
            name: pl.concat([request.compute_iteration(step) for step in request.selected_iterations])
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

        def _advance_cohort_step(self):
            pass

        def create_and_get_asset(self):
            raise AssertionError("The test coordinator must use its live callback.")

        def get(self, *, step_consumer=None, requirements=None):
            if step_consumer is None:
                return SimpleNamespace(current_iteration=self.current_step)
            for step in (1, 2):
                self.current_step = step
                events.append((self.replication, step))
                step_consumer(step, None)
            return None

    coordinators = {replication: FakeCoordinator(replication) for replication in (0, 1)}
    for context in results.run_contexts:
        context.run.coordinated_run_asset = coordinators[context.replication]
    outputs = results.get_all(**requests)
    table = outputs["table"]
    rows = table.collect()
    assert events == [(0, 1), (0, 2), (1, 1), (1, 2)]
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
        compute=lambda: requests["trips"].get().with_columns(plus_one=pl.col("trip_count") + 1),
    )
    derived.cache_path = tmp_path / "cached-derived.parquet"
    derived.hash_path = tmp_path / "cached-derived.inputs-hash"
    expected_derived = derived.get()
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
        compute=lambda: dependency.get().group_by(["replication", "scenario", "step"]).len()
        .join(reference.get(), how="cross"),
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

    results.first_run.coordinated_run_asset = SimpleNamespace(get=unexpected_execution)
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
        request.get()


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
        "Advance the cohort through configured steps, using valid checkpoints when available",
    ]
    assert description["lanes"][0]["step_outputs"] == {1: ["trips", "steps"], 2: ["trips"]}
    assert description["temporary_storage"]["limit_bytes"] is None
    assert "Polars spill" in description["temporary_storage"]["note"]
    assert "not tracked" in description["temporary_storage"]["note"]


def test_explain_reports_existing_metric_cache(tmp_path, monkeypatch):
    results = _results(tmp_path, replication=0)
    metric = results.metrics.trip_count(by_variable="mode")
    metric.get()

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
        context.run.coordinated_run_asset = SimpleNamespace(
            _advance_cohort_step=unexpected_simulation, _is_running=False,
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
        compute=lambda: request.get().group_by(["scenario", "replication", "step"]).len()
        .join(reference.get(), how="cross"),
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
        context.run.coordinated_run_asset = SimpleNamespace(
            _advance_cohort_step=unexpected_simulation, _is_running=False,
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
    value = metric.get()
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


def test_result_tables_use_completed_iterations_after_early_stop(tmp_path):
    """Label final outputs correctly and omit iterations the run never reached."""
    results = _results(tmp_path, replication=0)
    run = results.first_run
    run.scenario = "default"
    run.coordinated_run_asset = SimpleNamespace(
        get=lambda: SimpleNamespace(
            current_iteration=1
        )
    )

    tables = results.get_all(
        final=results.tables.plan_steps(),
        history=results.tables.plan_steps(steps="all"),
    )

    assert tables["final"].collect()["step"].unique().to_list() == [1]
    assert tables["history"].collect()["step"].unique().to_list() == [1]


def test_trip_count_metrics_keep_selected_iterations(tmp_path, monkeypatch):
    """Check that metric tables keep iteration when several iterations are selected."""
    results = _results(tmp_path, replication=0)

    trip_count = results.metrics.trip_count(
        by_variable="mode",
        steps=[1, 2],
    ).get().sort(["step", "mode"])

    assert trip_count["step"].to_list() == [1, 1, 2, 2]
    assert trip_count["trip_count"].to_list() == pytest.approx([2.0, 1.0, 2.0, 1.0])


@pytest.mark.parametrize("per_person", [False, True])
def test_trip_count_reduces_live_tables_without_resolving_assets(tmp_path, monkeypatch, per_person):
    """A runner can reduce the same tables while a simulation step is live."""
    results = _results(tmp_path, replication=0)
    metric = results.metrics._trip_count(
        output_column="trip_count", group_columns=["mode"], per_person=per_person,
        iterations=2,
    )
    with asset_resolution_context():
        plan_steps = metric.plan_steps.get()
        demand_groups = metric.demand_groups.get()
        expected = metric.create_and_get_asset()

    def unexpected_get():
        raise AssertionError("Reducing live tables must not resolve the run again.")

    monkeypatch.setattr(metric.plan_steps, "get", unexpected_get)
    monkeypatch.setattr(metric.demand_groups, "get", unexpected_get)
    actual = metric.reduce_tables(plan_steps, demand_groups)
    assert_frame_equal(actual, expected)


def test_iteration_trip_count_can_group_by_home_zone_from_demand_groups(tmp_path, monkeypatch):
    """Check saved iteration plan steps can use resident zone columns from demand groups."""
    results = _results(tmp_path, replication=0)

    trip_count = results.metrics.trip_count(
        by_zone="home_zone",
        inner_zone_residents_only=True,
        steps=[1, 2],
    ).get().sort(["step", "home_zone_id"])

    assert trip_count["step"].to_list() == [1, 1, 2, 2]
    assert trip_count["home_zone_id"].to_list() == ["z1", "z2", "z1", "z2"]
    assert trip_count["trip_count"].to_list() == pytest.approx([2.0, 1.0, 2.0, 1.0])


def test_iteration_travel_metrics_can_group_by_demand_group_columns(tmp_path, monkeypatch):
    """Check saved iteration travel metrics can use columns stored on demand groups."""
    results = _results(tmp_path, replication=0)

    distance = results.metrics.travel_distance(
        by_zone="home_zone",
        steps=[1, 2],
    ).get().sort(["step", "home_zone_id"])
    time = results.metrics.travel_time(
        by_variable="csp",
        steps=[1, 2],
    ).get().sort(["step", "csp"])

    assert distance["home_zone_id"].to_list() == ["z1", "z2", "z1", "z2"]
    assert distance["travel_distance"].to_list() == pytest.approx([10.0, 2.5, 20.0, 5.0])
    assert time["csp"].to_list() == ["retired", "worker", "retired", "worker"]
    assert time["travel_time"].to_list() == pytest.approx([0.5, 2.0, 0.5, 2.0])


def test_iteration_emissions_use_quantity_stored_on_plan_steps(tmp_path, monkeypatch):
    """Check saved iteration emissions do not need iteration-scoped cost tables."""
    results = _results(tmp_path, replication=0)

    emissions = results.metrics.ghg_emissions(
        by_variable="mode",
        steps=[1, 2],
    ).get().sort(["step", "mode"])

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

    emissions = results.metrics.ghg_emissions(
        by_variable="mode",
        steps=[1, 2],
    ).get().sort(["step", "mode"])

    assert emissions["step"].to_list() == [1, 1, 2, 2]
    assert emissions["mode"].to_list() == ["car", "walk", "car", "walk"]
    assert emissions["ghg_emissions"].to_list() == pytest.approx([2.0, 0.5, 2.0, 0.5])


def test_iteration_final_state_metrics_use_demand_group_columns(tmp_path, monkeypatch):
    """Check saved iteration final-state metrics can join demand-group dimensions."""
    results = _results(tmp_path, replication=0)

    immobility = results.metrics.immobility(
        steps=[1, 2],
    ).get().sort(["step", "csp"])
    demand_group = results.metrics.trip_count_by_demand_group(
        steps=[1, 2],
    ).get().sort(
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

    absolute = results.metrics.trip_count(by_variable="mode").get().sort("mode")
    per_person = results.metrics.trip_count(by_variable="mode", normalize_by="person_count", normalize_scope="study_area").get().sort("mode")
    share = results.metrics.trip_count(by_variable="mode", normalize_by="metric_total", normalize_scope="study_area").get().sort("mode")

    assert absolute["trip_count"].to_list() == pytest.approx([2.0, 1.0])
    assert per_person["trip_count_per_person"].to_list() == pytest.approx([2.0 / 3.0, 1.0 / 3.0])
    assert share["trip_count_share"].to_list() == pytest.approx([2.0 / 3.0, 1.0 / 3.0])


def test_metrics_can_group_by_origin_and_destination_zone(tmp_path, monkeypatch):
    """Check explicit zone dimensions select the matching plan-step zone id."""
    results = _results(tmp_path)

    by_origin = results.metrics.trip_count(by_zone="origin_zone").get().sort("origin_zone_id")
    by_destination = results.metrics.trip_count(by_zone="destination_zone").get().sort("destination_zone_id")

    assert by_origin["origin_zone_id"].to_list() == ["z1", "z2"]
    assert by_origin["trip_count"].to_list() == pytest.approx([2.0, 1.0])
    assert by_destination["destination_zone_id"].to_list() == ["z3", "z4"]
    assert by_destination["trip_count"].to_list() == pytest.approx([2.0, 1.0])


def test_metrics_can_group_by_origin_destination_pairs(tmp_path, monkeypatch):
    """Check multiple zone dimensions return OD contribution tables."""
    results = _results(tmp_path)

    od_trips = results.metrics.trip_count(
        by_zone=["origin_zone", "destination_zone"],
    ).get().sort("origin_zone_id")
    od_distance = results.metrics.travel_distance(
        by_zone=["origin_zone", "destination_zone"],
    ).get().sort("origin_zone_id")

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

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    metric = results.metrics.trip_count(
        by_zone="home_zone",
        normalize_by="person_count",
        normalize_scope="zone",
    ).get().sort("home_zone_id")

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

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    trips = results.metrics.trip_count(
        by_zone=["origin_zone", "destination_zone"],
        inner_zone_residents_only=True,
    ).get()
    distance = results.metrics.travel_distance(
        normalize_by="person_count",
        normalize_scope="study_area",
        inner_zone_residents_only=True,
    ).get()

    assert trips["origin_zone_id"].to_list() == ["z1"]
    assert trips["destination_zone_id"].to_list() == ["z3"]
    assert trips["trip_count"].to_list() == pytest.approx([2.0])
    assert distance["travel_distance_per_person"].to_list() == pytest.approx([10.0])


def test_compact_travel_distance_api_uses_public_travel_distance_name(tmp_path, monkeypatch):
    """Check travel distance replaces the old distance public name."""
    results = _results(tmp_path)

    by_mode = results.metrics.travel_distance(by_variable="mode", normalize_by="person_count", normalize_scope="study_area").get().sort("mode")
    by_mode_from_generic_metric = results.metrics.metric(
        "travel_distance",
        by_variable="mode",
        normalize_by="person_count",
        normalize_scope="study_area",
    ).get().sort("mode")
    by_csp = results.metrics.travel_distance(
        by_variable="csp",
        normalize_by="person_count",
        normalize_scope="study_area",
    ).get().sort("csp")
    total = results.metrics.travel_distance().get()

    assert "travel_distance_per_person" in by_mode.columns
    assert by_mode["travel_distance_per_person"].to_list() == pytest.approx([10.0, 2.0])
    assert by_mode_from_generic_metric.equals(by_mode)
    assert by_csp["travel_distance_per_person"].to_list() == pytest.approx([2.0, 10.0])
    assert total["travel_distance"].to_list() == pytest.approx([36.0])


def test_compact_time_cost_and_emissions_metrics(tmp_path, monkeypatch):
    """Check non-trip quantities use the same compact metric API."""
    results = _results(tmp_path)

    travel_time = results.metrics.travel_time(normalize_by="person_count", normalize_scope="study_area").get()
    cost = results.metrics.cost(normalize_by="person_count", normalize_scope="study_area").get()
    emissions = results.metrics.ghg_emissions(normalize_by="person_count", normalize_scope="study_area").get()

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

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=2,
    )

    distance = results.metrics.travel_distance(by_zone="home_zone").get().sort("home_zone_id")

    assert distance["home_zone_id"].to_list() == ["z1", "z2"]
    assert distance["travel_distance"].to_list() == pytest.approx([30.0, 2.5])
    assert distance["travel_distance_std"].to_list() == pytest.approx([14.1421356237, 3.5355339059])
    assert distance["n_replications"].to_list() == [2, 2]


def test_compact_metrics_can_filter_demand_groups(tmp_path, monkeypatch):
    """Check metrics can focus on selected resident home zones or CSPs."""
    results = _results(tmp_path)

    z1_trips = results.metrics.trip_count(by_variable="mode", home_zone_ids="z1").get().sort("mode")
    worker_distance = results.metrics.travel_distance(
        by_variable="mode",
        normalize_by="person_count",
        normalize_scope="study_area",
        csp="worker",
    ).get().sort("mode")
    selected_emissions = results.metrics.ghg_emissions(
        by_variable="mode",
        home_zone_ids=["z1"],
        csp=["worker"],
    ).get().sort("mode")
    walk_trips = results.metrics.trip_count(by_variable="mode", modes="walk").get().sort("mode")
    selected_mode_distance = results.metrics.travel_distance(modes=["walk"]).get().sort("scenario")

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

    results.metrics.trip_count(
        by_variable="activity",
        normalize_by="person_count",
        normalize_scope="study_area",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference="external",
        reference_view="values",
    ).get()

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

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    metric = results.metrics.trip_count(
        by_variable="mode",
        by_zone="home_zone",
        normalize_by="metric_total",
        normalize_scope="zone",
        inner_zone_residents_only=True,
    ).get().sort(["home_zone_id", "mode"])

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

    distance = results.metrics.travel_distance(
        by_variable="mode",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
    ).get().sort("mode")
    share = results.metrics.trip_count(
        by_variable="mode",
        normalize_by="metric_total", normalize_scope="study_area",
        reference="external",
    ).get().sort("mode")
    overall = results.metrics.travel_time(
        normalize_by="person_count",
        normalize_scope="study_area",
        reference="external",
    ).get()
    trip_count = results.metrics.trip_count(
        normalize_by="person_count",
        normalize_scope="study_area",
        reference="external",
    ).get()
    trip_count_values = results.metrics.trip_count(
        by_variable="mode",
        reference="external",
        reference_view="values",
    ).get().sort(["series", "mode"])
    trip_count_without_reference = results.metrics.trip_count(
        normalize_by="person_count",
        normalize_scope="study_area",
    ).get()
    inner_zone_reference_plot = results.metrics.trip_count(
        by_variable="mode",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference="external",
    ).get()
    reference_values_plot = results.metrics.trip_count(
        by_variable="activity",
        output="plot",
        reference="external",
        reference_view="values",
    ).get()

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
                "activity_seq_id": [1, 1],
                "home_zone_id": ["z1", "z2"],
                "country": ["fr", "fr"],
                "activity": ["work", "shop"],
                "mode": ["car", "walk"],
                "travel_time": [1.0, 1.0],
                "distance": [8.0, 4.0],
                "n_persons": [2.0, 8.0],
            }
        ),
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

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=1,
    )

    trip_count = results.metrics.trip_count(
        normalize_by="person_count",
        normalize_scope="study_area",
        reference="external",
    ).get()

    assert trip_count["trip_count_per_person"].to_list() == pytest.approx([1.0])
    assert trip_count["trip_count_per_person_reference"].to_list() == pytest.approx([1.0])


def test_metrics_can_use_scenario_reference(tmp_path, monkeypatch):
    """Check metric tables can compare scenarios without keeping reference rows."""
    results = _results(tmp_path, scenarios=["default", "test"])

    distance = results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
    ).get().sort("mode")

    assert distance["scenario"].to_list() == ["test", "test"]
    assert distance["mode"].to_list() == ["car", "walk"]
    assert distance["reference_source"].to_list() == ["scenario:default", "scenario:default"]
    assert distance["travel_distance"].to_list() == pytest.approx([36.0, 9.0])
    assert distance["travel_distance_reference"].to_list() == pytest.approx([30.0, 6.0])
    assert distance["gap"].to_list() == pytest.approx([6.0, 3.0])
    assert distance["gap_std"].to_list() == pytest.approx([0.0, 0.0])
    assert distance["relative_gap"].to_list() == pytest.approx([0.2, 0.5])

    distance_values = results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
        reference_view="values",
    ).get().sort(["series", "scenario", "mode"])

    assert distance_values["scenario"].to_list() == ["test", "test", "default", "default"]
    assert distance_values["series"].to_list() == ["model", "model", "reference", "reference"]
    assert distance_values["reference_source"].to_list() == [
        None,
        None,
        "scenario:default",
        "scenario:default",
    ]
    assert distance_values["travel_distance"].to_list() == pytest.approx([36.0, 9.0, 30.0, 6.0])

    emissions_by_home_zone = results.metrics.ghg_emissions(
        by_zone="home_zone",
        inner_zone_residents_only=True,
        reference=("scenario", "default"),
    ).get().sort("home_zone_id")

    assert emissions_by_home_zone["scenario"].to_list() == ["test", "test"]
    assert emissions_by_home_zone["home_zone_id"].to_list() == ["z1", "z2"]
    assert emissions_by_home_zone["ghg_emissions"].to_list() == pytest.approx([3.0, 0.75])
    assert emissions_by_home_zone["ghg_emissions_reference"].to_list() == pytest.approx([3.0, 0.75])
    assert emissions_by_home_zone["gap"].to_list() == pytest.approx([0.0, 0.0])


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

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios=["default", "test"],
        n_replications=2,
        sensitivity_cases=[None, sensitivity_case],
    )

    distance = results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
    ).get().sort(["sensitivity_case", "mode"])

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
        return run_asset

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios=["default", "test"],
        n_replications=1,
    )

    trip_count = results.metrics.trip_count(
        by_zone="home_zone",
        by_variable="mode",
        reference=("scenario", "default"),
    ).get().sort(["home_zone_id", "mode"])

    assert trip_count["home_zone_id"].to_list() == ["z1", "z1", "z2"]
    assert trip_count["mode"].to_list() == ["car", "walk/public_transport/walk", "walk"]
    assert trip_count["trip_count"].to_list() == pytest.approx([0.0, 2.0, 1.0])
    assert trip_count["trip_count_reference"].to_list() == pytest.approx([2.0, 0.0, 1.0])
    assert trip_count["gap"].to_list() == pytest.approx([-2.0, 2.0, 0.0])


def test_iteration_metrics_can_use_scenario_reference(tmp_path, monkeypatch):
    """Check scenario references match rows by iteration."""
    results = _results(tmp_path, scenarios=["default", "test"], replication=0)

    distance = results.metrics.travel_distance(
        by_variable="mode",
        steps=[1, 2],
        reference=("scenario", "default"),
    ).get().sort(["step", "mode"])

    assert distance["scenario"].to_list() == ["test", "test", "test", "test"]
    assert distance["step"].to_list() == [1, 1, 2, 2]
    assert distance["mode"].to_list() == ["car", "walk", "car", "walk"]
    assert distance["travel_distance"].to_list() == pytest.approx([13.0, 4.0, 26.0, 8.0])
    assert distance["travel_distance_reference"].to_list() == pytest.approx([10.0, 2.5, 20.0, 5.0])
    assert distance["gap"].to_list() == pytest.approx([3.0, 1.5, 6.0, 3.0])

    distance_values_plot = results.metrics.travel_distance(
        by_variable="mode",
        steps=[1, 2],
        reference=("scenario", "default"),
        reference_view="values",
        output="plot",
    ).get()

    assert isinstance(distance_values_plot, BaseFigure)


def test_activity_and_bin_dimensions_are_available(tmp_path, monkeypatch):
    """Check activity, distance bins, and time bins are analysis dimensions."""
    results = _results(tmp_path)

    by_activity = results.metrics.travel_distance(
        by_variable="activity",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
    ).get().sort("activity")
    by_distance_bin = results.metrics.trip_count(by_variable="distance_bin").get().sort("distance_bin")
    by_time_bin = results.metrics.travel_time(
        by_variable="time_bin",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
    ).get()

    assert by_activity["activity"].to_list() == ["shop", "work"]
    assert by_activity["travel_distance_per_person"].to_list() == pytest.approx([2.0, 10.0])
    assert by_distance_bin["trip_count"].sum() == pytest.approx(3.0)
    assert "travel_time_per_person_reference" in by_time_bin.columns


def test_immobility_and_demand_group_metrics_remain_special_methods(tmp_path, monkeypatch):
    """Check special result products keep their explicit names."""
    results = _results(tmp_path)

    immobility = results.metrics.immobility(reference="external").get().sort("csp")
    demand_group = results.metrics.trip_count_by_demand_group().get().sort("home_zone_id")

    assert immobility["p_immobility_reference"].to_list() == pytest.approx([0.1, 0.2])
    assert demand_group["n_trips_per_person"].to_list() == pytest.approx([1.0, 1.0])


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

    results = GroupDayTripsResults(
        run=run,
        day_type="weekday",
        scenarios="default",
        n_replications=2,
    )

    share = results.metrics.trip_count(by_variable="mode", normalize_by="metric_total", normalize_scope="study_area").get().sort("mode")

    assert share["mode"].to_list() == ["car", "walk"]
    assert share["trip_count_share"].to_list() == pytest.approx([5.0 / 6.0, 1.0 / 6.0])


def test_activity_duration_distribution_and_time_series_are_model_only_by_default(tmp_path, monkeypatch):
    """Check time-distribution products can opt into survey rows."""
    results = _results(tmp_path)

    duration = results.metrics.activity_duration_distribution(bin_width_minutes=60).get()
    duration_with_external = results.metrics.activity_duration_distribution(
        reference="external",
        bin_width_minutes=60,
    ).get()
    time_series = results.metrics.activity_time_series(interval_minutes=60).get()
    time_series_with_external = results.metrics.activity_time_series(
        reference="external",
        interval_minutes=60,
    ).get()

    assert {"model"} == set(duration["source"].to_list())
    assert {"model", "survey"} == set(duration_with_external["source"].to_list())
    assert {"model"} == set(time_series["source"].to_list())
    assert {"model", "survey"} == set(time_series_with_external["source"].to_list())


def test_activity_duration_distribution_and_time_series_can_plot(tmp_path, monkeypatch):
    """Check time-distribution products can return figures."""
    results = _results(tmp_path)

    duration_fig = results.metrics.activity_duration_distribution(
        bin_width_minutes=60,
        output="plot",
        width=640,
        height=360,
    ).get()
    time_series_fig = results.metrics.activity_time_series(
        interval_minutes=60,
        output="plot",
        width=640,
        height=360,
    ).get()

    assert isinstance(duration_fig, BaseFigure)
    assert duration_fig.layout.title.text == "Activity duration distribution"
    assert duration_fig.layout.width == 640
    assert isinstance(time_series_fig, BaseFigure)
    assert time_series_fig.layout.title.text == "Activity time series"
    assert time_series_fig.layout.width == 640


def test_opportunity_occupation_returns_table(tmp_path, monkeypatch):
    """Check opportunity occupation keeps capacities with modeled duration."""
    results = _results(tmp_path)

    occupation = results.metrics.opportunity_occupation().get().sort("activity")

    assert occupation["transport_zone_id"].to_list() == ["z4", "z3"]
    assert occupation["activity"].to_list() == ["shop", "work"]
    assert occupation["duration"].to_list() == pytest.approx([0.75, 17.0])
    assert occupation["opportunity_occupation"].to_list() == pytest.approx([0.075, 0.85])
    assert occupation["n_replications"].to_list() == [2, 2]


def test_opportunity_occupation_plot_uses_zone_helpers(tmp_path, monkeypatch):
    """Check opportunity occupation can be mapped by activity or as one activity."""
    results = _results(tmp_path)
    zone_calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")
    grid_calls = _record_metric_plot(monkeypatch, "plot_metric_grid_by_zone")

    grid_fig = results.metrics.opportunity_occupation(output="plot").get()
    zone_fig = results.metrics.opportunity_occupation(activity="work", output="plot").get()

    assert isinstance(grid_fig, BaseFigure)
    assert isinstance(zone_fig, BaseFigure)
    assert grid_calls[0]["kwargs"]["metric"] == "opportunity_occupation"
    assert grid_calls[0]["kwargs"]["variable_column"] == "activity"
    assert zone_calls[0]["args"][1]["activity"].unique().to_list() == ["work"]


def test_metric_output_plot_returns_report_figure(tmp_path, monkeypatch):
    """Check compact metric methods can return Plotly figures."""
    results = _results(tmp_path)

    fig = results.metrics.travel_distance(
        by_variable="mode",
        normalize_by="person_count", normalize_scope="study_area",
        reference="external",
        output="plot",
        width=640,
        height=360,
    ).get()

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

    fig = results.metrics.travel_distance(by_variable="mode", normalize_by="person_count", normalize_scope="study_area", output="plot").get()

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
    results = GroupDayTripsResults(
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
    results = GroupDayTripsResults(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default", "test"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    values = results.metrics.trip_count(by_variable="mode", reference="external").get()
    assert values.select("scenario", "sensitivity_case").unique().height == 4
    assert values["trip_count_reference"].null_count() == 0
    plot = results.metrics.trip_count(
        by_variable="mode", reference="external", output="plot", show_sensitivity=True,
    ).get()
    assert len(plot.data) == 4


@pytest.mark.parametrize("method", ["activity_duration_distribution", "activity_time_series"])
def test_activity_survey_reference_covers_each_sensitivity_case(tmp_path, method):
    case = SensitivityCase(
        case_id="car_1", parameter_name="car.cost", variation_type="relative",
        variation_value=-0.2, variation_label="−20%",
    )
    results = GroupDayTripsResults(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default", "test"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    values = getattr(results.metrics, method)(reference="external").get()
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
    results = GroupDayTripsResults(
        run=_run_factory(tmp_path), day_type="weekday", scenarios=["default", "test"],
        n_replications=1, sensitivity_cases=[None, case],
    )
    calls = _record_metric_plot(monkeypatch, helper)
    getattr(results.metrics, method)(output="plot", show_sensitivity=True).get()
    frame = calls[0]["args"][frame_argument]
    assert frame.select("scenario", "sensitivity_case").unique().height == 4
    assert len(calls[0]["kwargs"]["scenario_titles"]) == 4


def test_metric_plot_uses_line_chart_for_multiple_iterations(tmp_path, monkeypatch):
    """Check metric plots use iteration lines when several iterations are selected."""
    results = _results(tmp_path)

    fig = results.metrics.travel_distance(
        by_variable="mode",
        steps=[1, 2],
        output="plot",
        width=640,
        height=360,
    ).get()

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

    fig = results.metrics.travel_distance(
        by_variable="mode",
        reference=("scenario", "default"),
        output="plot",
    ).get()

    assert isinstance(fig, BaseFigure)
    assert fig.layout.title.text == "Gap to reference: Travel distance by mode"
    assert all(trace.type == "bar" for trace in fig.data)
    assert [trace.name for trace in fig.data] == ["test"]
    assert list(fig.data[0].x) == ["car", "walk"]
    assert list(fig.data[0].y) == pytest.approx([6.0, 3.0])


def test_metric_plots_use_scenario_titles_when_available(tmp_path, monkeypatch):
    """Check plot legends show scenario titles while tables keep scenario names."""
    results = _titled_results(tmp_path)

    table = results.metrics.travel_distance(by_variable="mode").get()
    fig = results.metrics.travel_distance(by_variable="mode", output="plot").get()

    assert table["scenario"].unique(maintain_order=True).to_list() == ["default", "test"]
    assert [trace.name for trace in fig.data] == ["Reference", "Project test"]


def test_metric_plots_can_filter_scenarios(tmp_path, monkeypatch):
    """Check that plot methods can select one scenario from the result set."""
    results = _results(tmp_path, scenarios=["default", "test"])

    fig = results.metrics.trip_count(
        by_variable="mode",
        normalize_by="metric_total", normalize_scope="study_area",
        output="plot",
        scenarios="test",
    ).get()

    assert [trace.name for trace in fig.data] == ["test"]


def test_home_zone_metric_plot_uses_map_helper(tmp_path, monkeypatch):
    """Check home-zone metric plots are maps over loaded scenarios."""
    results = _results(tmp_path, scenarios=["default", "test"])
    calls = _record_metric_plot(monkeypatch, "plot_metric_by_zone")

    fig = results.metrics.travel_distance(
        by_zone="home_zone",
        normalize_by="person_count", normalize_scope="zone",
        output="plot",
        width=640,
        height=360,
    ).get()
    results.metrics.travel_distance(
        by_zone="home_zone",
        normalize_by="person_count", normalize_scope="zone",
        output="plot",
    ).get()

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

    fig = results.metrics.trip_count(
        by_zone="home_zone",
        by_variable="mode",
        normalize_by="metric_total",
        normalize_scope="zone",
        output="plot",
        width=640,
        height=360,
    ).get()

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

    fig = results.metrics.trip_count(
        by_variable="mode",
        by_zone="home_zone",
        normalize_by="metric_total",
        normalize_scope="zone",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference=("scenario", "default"),
    ).get()

    assert isinstance(fig, BaseFigure)
    assert calls[0]["kwargs"]["metric"] == "gap"
    assert calls[0]["kwargs"]["title"] == "Gap to reference: Trip count share by home zone and mode"
    assert calls[0]["kwargs"]["diverging_center"] == 0.0
    assert calls[0]["args"][1]["scenario"].unique(maintain_order=True).to_list() == ["test"]

    emissions_fig = results.metrics.ghg_emissions(
        by_zone="home_zone",
        output="plot",
        inner_zone_residents_only=True,
        steps="last",
        reference=("scenario", "default"),
    ).get()

    assert isinstance(emissions_fig, BaseFigure)
    assert zone_calls[0]["kwargs"]["metric"] == "gap"
    assert zone_calls[0]["kwargs"]["zone_column"] == "home_zone_id"
    assert zone_calls[0]["kwargs"]["title"] == "Gap to reference: Ghg emissions by home zone"
    assert zone_calls[0]["kwargs"]["diverging_center"] == 0.0
    assert zone_calls[0]["args"][1]["home_zone_id"].to_list() == ["z1", "z2"]
    assert zone_calls[0]["args"][1]["gap"].to_list() == pytest.approx([0.0, 0.0])


def test_origin_destination_metric_plot_uses_flow_map_helper(tmp_path, monkeypatch):
    """Check OD metric plots use the flow-map helper with default top-N filtering."""
    results = _results(tmp_path, scenarios=["default", "test"])
    calls = _record_metric_plot(monkeypatch, "plot_metric_flows_by_zone")

    fig = results.metrics.ghg_emissions(
        by_zone=["origin_zone", "destination_zone"],
        output="plot",
        width=640,
        height=360,
        n_largest=50,
        min_value=1.0,
    ).get()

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
    """Check figures and references are requested from metric methods."""
    results = _results(tmp_path)

    assert not hasattr(results, "plots")
    assert not hasattr(results.diagnostics, "survey")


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
        results.metrics.trip_count(by_variable="mode", output="plot", scenarios="other").get()


def test_single_replication_keeps_multi_seed_schema(tmp_path, monkeypatch):
    """Check that one seed still returns the multi-seed schema."""
    results = _results(tmp_path, replication=0)

    metric = results.metrics.travel_distance(normalize_by="person_count", normalize_scope="study_area").get()

    assert metric["travel_distance_per_person"].to_list() == pytest.approx([25.0 / 3.0])
    assert metric["travel_distance_per_person_std"].to_list() == [None]
    assert metric["n_replications"].to_list() == [1]


def test_results_rejects_invalid_replication(tmp_path, monkeypatch):
    """Check that invalid seed indices fail before any run is built."""

    with pytest.raises(ValueError, match="n_replications=2"):
        GroupDayTripsResults(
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
