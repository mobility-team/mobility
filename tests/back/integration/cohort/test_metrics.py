import polars as pl
import pytest
from polars.testing import assert_frame_equal

from batch_test_support import resolve_for_test
from cohort_support import make_setup, _test_model, _test_results
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.plans.plan_updater import PlanUpdater
from mobility.trips.group_day_trips.results.assets.metric import Metric


@pytest.mark.usefixtures("internal_asset_execution")
def test_custom_demand_group_metric_does_not_run_steps(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0),)
    dependency = results.tables.demand_groups(steps="all")
    metric = Metric(
        name="custom_group_count", results=results, dependencies=[dependency],
        planned_outputs=dependency.planned_outputs, query={},
        compute=lambda: resolve_for_test(dependency).group_by(["scenario", "step"]).len(),
    )
    metric.cache_path = tmp_path / "groups.parquet"
    metric.hash_path = tmp_path / "groups.inputs-hash"

    def unexpected_step(*args, **kwargs):
        raise AssertionError("The demand-group metric must not run a simulation step.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", unexpected_step)
    opportunities = results.tables._table("opportunities", iterations="last")
    assert "No simulation" in results.explain(opportunities=opportunities)["simulation"]
    values = results.get_all(custom=metric, groups=dependency, opportunities=opportunities)
    expected = values["groups"].collect().group_by(["scenario", "step"]).len()
    assert_frame_equal(values["custom"].sort(expected.columns), expected.sort(expected.columns))
    assert set(values["opportunities"].collect()["scenario"]) == {"default", "project"}
    values["groups"].close()
    values["opportunities"].close()

    derived = Metric(
        name="groups_and_population", results=results, dependencies=[metric, dependency],
        planned_outputs=dependency.planned_outputs, query={},
        compute=lambda: resolve_for_test(metric).lazy().join(
            resolve_for_test(dependency).group_by("scenario", "step").agg(pl.col("n_persons").sum().alias("people")),
            on=["scenario", "step"],
        ),
    )
    derived.cache_path = tmp_path / "derived-groups.parquet"
    derived.hash_path = tmp_path / "derived-groups.inputs-hash"
    metric.hash_path.unlink()
    assert "No simulation" in results.explain(derived=derived)["simulation"]
    combined = results.get_all(derived=derived)["derived"]
    assert_frame_equal(combined.drop("people").sort(expected.columns), expected.sort(expected.columns))
    assert (combined["people"] > 0).all()
    derived.hash_path.unlink()
    shared = results.get_all(derived=derived, groups=dependency)
    assert_frame_equal(shared["derived"].sort(combined.columns), combined.sort(combined.columns))
    assert not shared["groups"].collect().is_empty()
    shared["groups"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_custom_table_metric_shares_cohort_execution(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data, n_steps=1, n_replications=2)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    dependency = results.tables.plan_steps(steps="all")

    class Reference(FileAsset):
        def __init__(self):
            super().__init__({"version": 1}, tmp_path / "reference.parquet")

        def create_and_get_asset(self):
            pl.DataFrame({"factor": [2]}).write_parquet(self.cache_path)
            return self.get_cached_asset()

        def get_cached_asset(self):
            return pl.scan_parquet(self.cache_path)

    reference = Reference()
    custom = Metric(
        name="custom_step_rows", results=results, dependencies=[dependency, reference],
        planned_outputs=dependency.planned_outputs, query={},
        compute=lambda: resolve_for_test(dependency).group_by(["replication", "scenario", "step"]).len()
        .join(resolve_for_test(reference), how="cross"),
    )
    custom.cache_path = tmp_path / "custom.parquet"
    custom.hash_path = tmp_path / "custom.inputs-hash"
    independent = Metric(
        name="reference_only", results=results, dependencies=[reference], query={},
        compute=lambda: resolve_for_test(reference).select(value=pl.col("factor") * 2),
    )
    independent.cache_path = tmp_path / "reference-only.parquet"
    independent.hash_path = tmp_path / "reference-only.inputs-hash"
    assert "No simulation" in results.explain(reference=independent)["simulation"]
    description = results.explain(custom=custom, reference=independent,
                                  table=results.tables.plan_steps(steps="all"))
    assert all(lane["final_costs"] == "not needed" and lane["inner_flow_diagnostics"] == "not needed"
               for lane in description["lanes"])
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        assert not kwargs["keep_inner_flows"]
        steps.append((coordinator.runs[coordinator.run_keys[0]].replication, iteration))
        return advance(coordinator, iteration, *args, **kwargs)

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("Explicit step tables do not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    values = results.get_all(
        custom=custom, reference=independent, table=results.tables.plan_steps(steps="all"),
    )
    expected = (values["table"].collect().group_by(["replication", "scenario", "step"]).len()
                .with_columns(factor=pl.lit(2, dtype=pl.Int64)))
    assert_frame_equal(values["custom"].sort(expected.columns), expected.sort(expected.columns))
    assert values["reference"]["value"].to_list() == [4]
    assert steps == [(0, 1), (1, 1)]
    values["table"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_unknown_metric_dependency_does_not_split_supported_requests(test_data, monkeypatch, tmp_path):
    """Known tables and metrics still share a run alongside an unknown input."""
    setup = make_setup(test_data, n_steps=1)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])

    class CustomInput(InMemoryAsset):
        def __init__(self):
            super().__init__({"name": "independent custom input"})

        def create_and_get_asset(self):
            return pl.DataFrame({"value": [7]})

    source = CustomInput()
    custom = Metric(
        name="custom_unknown_input", results=results, dependencies=[source], query={},
        compute=lambda: resolve_for_test(source),
    )
    custom.cache_path = tmp_path / "custom.parquet"
    custom.hash_path = tmp_path / "custom.inputs-hash"
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        steps.append(iteration)
        return advance(coordinator, iteration, *args, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    values = results.get_all(
        custom=custom,
        trips=results.metrics.trip_count(by_variable="mode", steps="all"),
        table=results.tables.plan_steps(steps="all", columns=["scenario", "step", "mode"]),
    )
    assert steps == [1]
    assert values["custom"]["value"].to_list() == [7]
    assert set(values["table"].collect()["step"].to_list()) == {1}
    assert set(values["trips"]["step"].to_list()) == {1}
    values["table"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_requested_metric_and_derived_metric_share_the_cohort(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data, n_steps=1)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    trips = results.metrics.trip_count(by_variable="mode", steps="all")
    trips.cache_path = tmp_path / "trips.parquet"
    trips.hash_path = tmp_path / "trips.inputs-hash"
    derived = Metric(
        name="derived_trip_counts", results=results, dependencies=[trips],
        planned_outputs=trips.planned_outputs, query={},
        compute=lambda: resolve_for_test(trips).with_columns(doubled=pl.col("trip_count") * 2),
    )
    derived.cache_path = tmp_path / "derived.parquet"
    derived.hash_path = tmp_path / "derived.inputs-hash"
    outer = Metric(
        name="derived_again", results=results, dependencies=[derived],
        planned_outputs=trips.planned_outputs, query={},
        compute=lambda: resolve_for_test(derived).with_columns(added=pl.col("doubled") + 1),
    )
    outer.cache_path = tmp_path / "outer.parquet"
    outer.hash_path = tmp_path / "outer.inputs-hash"
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        steps.append(iteration)
        return advance(coordinator, iteration, *args, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    values = results.get_all(
        outer=outer, derived=derived, trips=trips,
        table=results.tables.plan_steps(steps="all", columns=["scenario", "step", "mode"]),
    )
    assert steps == [1]
    assert_frame_equal(values["derived"].drop("doubled"), values["trips"])
    assert values["derived"]["doubled"].to_list() == (values["trips"]["trip_count"] * 2).to_list()
    assert values["outer"]["added"].to_list() == (values["derived"]["doubled"] + 1).to_list()
    values["table"].close()
    steps.clear()
    cached = results.get_all(outer=outer)["outer"]
    assert steps == []
    assert_frame_equal(cached, values["outer"])

    # A missing upstream metric is scheduled with an unrequested chain, rather
    # than rebuilt separately by each derived metric's cache preparation.
    trips.hash_path.unlink()
    derived.hash_path.unlink()
    outer.hash_path.unlink()
    recomputed = results.get_all(outer=outer)["outer"]
    assert steps == [1]
    assert_frame_equal(recomputed, values["outer"])


@pytest.mark.usefixtures("internal_asset_execution")
def test_derived_metric_shares_metric_and_table_dependencies(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    trips = results.metrics.trip_count(by_variable="mode", steps=1)
    trips.cache_path = tmp_path / "trips.parquet"
    trips.hash_path = tmp_path / "trips.inputs-hash"
    table = results.tables.plan_steps(steps=1, columns=["scenario", "step", "mode"])
    derived = Metric(
        name="trips_and_rows", results=results, dependencies=[trips, table],
        planned_outputs=[*trips.planned_outputs, *table.planned_outputs], query={},
        compute=lambda: resolve_for_test(trips).lazy().join(
            resolve_for_test(table).group_by("scenario", "step").len(), on=["scenario", "step"],
        ),
    )
    derived.cache_path = tmp_path / "mixed.parquet"
    derived.hash_path = tmp_path / "mixed.inputs-hash"
    steps = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        steps.append(iteration)
        assert not kwargs["keep_inner_flows"]
        return advance(coordinator, iteration, *args, **kwargs)

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("Earlier-step dependencies do not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    values = results.get_all(derived=derived)["derived"]
    assert steps == [1]
    assert set(values["scenario"]) == {"default", "project"}
    assert (values["len"] > 0).all()


@pytest.mark.usefixtures("internal_asset_execution")
def test_derived_earlier_step_metric_does_not_build_final_outputs(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(setup, "weekday", scenarios=["default", "project"])
    trips = results.metrics.trip_count(by_variable="mode", steps=1)
    trips.cache_path = tmp_path / "first-trips.parquet"
    trips.hash_path = tmp_path / "first-trips.inputs-hash"
    derived = Metric(
        name="derived_first_step", results=results, dependencies=[trips],
        planned_outputs=trips.planned_outputs, query={},
        compute=lambda: resolve_for_test(trips).with_columns(doubled=pl.col("trip_count") * 2),
    )
    derived.cache_path = tmp_path / "derived.parquet"
    derived.hash_path = tmp_path / "derived.inputs-hash"
    assert results.explain(derived=derived)["lanes"][0]["final_costs"] == "not needed"
    retained = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, *args, **kwargs):
        retained.append(kwargs["keep_inner_flows"])
        return advance(coordinator, iteration, *args, **kwargs)

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("An earlier-step metric does not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    result = results.get_all(derived=derived)["derived"]
    assert not result.is_empty()
    assert retained == [False]


@pytest.mark.usefixtures("internal_asset_execution")
def test_custom_inner_flow_metric_keeps_final_flows(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    setup.parameters.adaptive_search.max_search_batches = 2
    results = _test_results(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0),)
    flows = results.tables.mnl_od_mode_flows()
    metric = Metric(
        name="custom_flow_rows", results=results, dependencies=[flows],
        planned_outputs=flows.planned_outputs, query={},
        compute=lambda: resolve_for_test(flows).group_by("scenario").len(),
    )
    metric.cache_path = tmp_path / "flow-rows.parquet"
    metric.hash_path = tmp_path / "flow-rows.inputs-hash"
    derived = Metric(
        name="derived_flow_rows", results=results, dependencies=[metric],
        planned_outputs=metric.planned_outputs, query={},
        compute=lambda: resolve_for_test(metric).with_columns(doubled=pl.col("len") * 2),
    )
    derived.cache_path = tmp_path / "derived-flow-rows.parquet"
    derived.hash_path = tmp_path / "derived-flow-rows.inputs-hash"
    lane = results.explain(derived=derived)["lanes"][0]
    assert lane["final_costs"] == "not needed"
    assert lane["inner_flow_diagnostics"] == "planned"
    advance = PooledRunAsset._advance_pooled_run_step
    retained = []
    batches = []
    fresh_calls = []
    estimate = PlanUpdater.estimate_mnl_allocation

    def record_fresh(updater, *args, **kwargs):
        fresh_calls.append(True)
        return estimate(updater, *args, **kwargs)

    def record_step(coordinator, iteration, *args, **kwargs):
        retained.append(kwargs["keep_inner_flows"])
        result = advance(coordinator, iteration, *args, **kwargs)
        batches.append(result[2]["search_batches"])
        return result

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("Inner-flow diagnostics do not need final costs.")

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    monkeypatch.setattr(PlanUpdater, "estimate_mnl_allocation", record_fresh)
    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    values = results.get_all(custom=metric, derived=derived)
    assert set(values["custom"]["scenario"]) == {"default", "project"}
    assert values["derived"]["doubled"].to_list() == (values["custom"]["len"] * 2).to_list()
    assert retained == [False, True]
    assert batches[-1] == 2
    assert len(fresh_calls) == 2  # One final diagnostic for each scenario.


@pytest.mark.usefixtures("internal_asset_execution")
def test_cached_metric_does_not_trigger_unneeded_final_costs(test_data, monkeypatch, tmp_path):
    setup = make_setup(test_data)
    results = _test_results(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0),)
    metric = results.metrics.trip_count(by_variable="mode")
    metric.cache_path = tmp_path / "cached.parquet"
    metric.hash_path = tmp_path / "cached.inputs-hash"
    expected = resolve_for_test(metric)
    derived = Metric(
        name="derived_cached_trips", results=results, dependencies=[metric],
        planned_outputs=metric.planned_outputs, query={},
        compute=lambda: resolve_for_test(metric).with_columns(doubled=pl.col("trip_count") * 2),
    )
    derived.cache_path = tmp_path / "derived-cached.parquet"
    derived.hash_path = tmp_path / "derived-cached.inputs-hash"
    lane = results.explain(cached=metric, derived=derived, steps=results.tables.plan_steps(steps=2))["lanes"][0]
    assert lane["final_costs"] == "not needed"
    assert lane["inner_flow_diagnostics"] == "not needed"

    def unexpected_final_costs(*args, **kwargs):
        raise AssertionError("A cached metric must not cause final costs to be built.")

    advance = PooledRunAsset._advance_pooled_run_step
    steps = []

    def record_step(coordinator, iteration, states, **kwargs):
        assert not kwargs["keep_inner_flows"]
        steps.append((iteration, len(coordinator.runs)))
        return advance(coordinator, iteration, states, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", unexpected_final_costs)
    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    values = results.get_all(cached=metric, derived=derived, steps=results.tables.plan_steps(steps=2))
    assert_frame_equal(values["cached"], expected)
    assert values["derived"]["doubled"].to_list() == (expected["trip_count"] * 2).to_list()
    assert steps == [(1, 2), (2, 2)]
    assert not values["steps"].collect().is_empty()
    values["steps"].close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_step_and_inner_flow_tables_do_not_build_final_costs(test_data, monkeypatch, tmp_path):
    """These tables use live step data and do not need post-update costs."""
    setup = make_setup(test_data)
    finalized = []
    finalize = PooledRunAsset._finalize_pooled_run

    def record_final(coordinator, *args, **kwargs):
        finalized.append(True)
        return finalize(coordinator, *args, **kwargs)

    monkeypatch.setattr(PooledRunAsset, "_finalize_pooled_run", record_final)

    def request_tables(results, include_final_costs):
        requests = {
            "steps": results.tables.plan_steps(steps=2),
            "costs": results.tables.costs(steps=2),
            "diagnostics": results.tables.step_metrics(steps=2),
            "search": results.tables.adaptive_search_diagnostics(),
            "transitions": results.tables.transitions(),
            "flows": results.tables.mnl_od_mode_flows(),
        }
        for name in ("trip_count", "travel_distance"):
            metric = getattr(results.metrics, name)(by_variable="mode", steps="all")
            metric.cache_path = tmp_path / f"{name}-{include_final_costs}.parquet"
            metric.hash_path = tmp_path / f"{name}-{include_final_costs}.hash"
            requests[name] = metric
        if include_final_costs:
            requests["final_costs"] = results.tables.costs()
        tables = results.get_all(**requests)
        values = {
            name: table if isinstance(table, pl.DataFrame) else table.collect()
            for name, table in tables.items()
        }
        for table in tables.values():
            if not isinstance(table, pl.DataFrame):
                table.close()
        return values

    actual = request_tables(_test_results(_test_model(setup,
        "weekday", scenarios=["default", "project"], replication=0,
    ),), False)
    assert finalized == []
    expected = request_tables(_test_results(_test_model(setup,
        "weekday", scenarios=["default", "project"], replication=0,
    ),), True)
    assert finalized == [True]
    for name, value in actual.items():
        keys = [column for column, dtype in value.schema.items() if dtype not in (pl.Float32, pl.Float64)]
        assert_frame_equal(value.sort(keys), expected[name].sort(keys),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
