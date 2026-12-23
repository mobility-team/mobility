import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import mobility
from batch_test_support import resolve_for_test
from cohort_support import make_setup, _test_model, _test_run, _test_results
from mobility.transport.graphs.modified.modifiers.speed_modifier import NewRoadModifier
from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset
from mobility.trips.group_day_trips.core.run import Run
from mobility.trips.group_day_trips.iterations.iterations import Iterations


@pytest.mark.usefixtures("internal_asset_execution")
def test_rejected_checkpoint_is_rewritten_from_recomputed_state(test_data, monkeypatch, tmp_path):
    """An incomplete state must be recomputed and saved before it can be resumed."""
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, n_steps=1, record_events=True)
    setup.parameters.outputs.checkpoint_each_step = True
    first = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    run = _test_run(first, "weekday")
    run._execute()
    asset = run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    original = pl.read_parquet(asset.cache_path)
    asset.hash_path.unlink()
    event_path = run.iteration_state_assets[0].transition_events_asset.cache_path
    original_events = pl.read_parquet(event_path)
    event_path.unlink()

    # Reusing the same cohort is still a new execution. It must not keep
    # the previous execution's checkpoint-saved flags.
    run._execute()
    asset = run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    event_path = run.iteration_state_assets[0].transition_events_asset.cache_path
    assert_frame_equal(pl.read_parquet(asset.cache_path).sort(original.columns),
                       original.sort(original.columns), check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert pl.read_parquet(event_path).height == original_events.height
    asset.hash_path.unlink()
    event_path.unlink()

    second = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    second_run = _test_run(second, "weekday")
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is None
               for member in second_run.pooled_run.runs.values())
    second_run._execute()
    asset = second_run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    event_path = second_run.iteration_state_assets[0].transition_events_asset.cache_path
    assert_frame_equal(pl.read_parquet(asset.cache_path).sort(original.columns),
                       original.sort(original.columns), check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    rewritten_events = pl.read_parquet(event_path)
    assert rewritten_events.schema == original_events.schema
    assert rewritten_events.height == original_events.height
    third = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    third_run = _test_run(third, "weekday")
    assert third_run.pooled_run._prepare_checkpoint_resume() == 1
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is not None
               for member in third_run.pooled_run.runs.values())
    # Recheck files when execution starts, not just when the cohort is built.
    asset.hash_path.unlink()
    third_run._execute()
    asset = third_run.iterations.iteration(1).checkpoint_assets()["current_plans"]
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is None
               for member in third_run.pooled_run.runs.values())
    assert_frame_equal(pl.read_parquet(asset.cache_path).sort(original.columns),
                       original.sort(original.columns), check_exact=False, rel_tol=1e-12, abs_tol=1e-9)


@pytest.mark.usefixtures("internal_asset_execution")
@pytest.mark.parametrize("record_events", [False, True])
def test_extended_run_reuses_checkpoint_before_a_future_cost_change(test_data, record_events, tmp_path, monkeypatch):
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, n_steps=1, record_events=record_events)
    setup.parameters.outputs.checkpoint_each_step = True
    zones = setup.population.inputs["transport_zones"]
    setup.modes[0] = mobility.CarMode(
        zones, generalized_cost_parameters=mobility.GeneralizedCostParameters(
            cost_of_distance=mobility.ParameterValue.by_step({1: 0.1, 3: 0.2}),
        ),
    )
    short = _test_model(setup, scenarios=["default", "project"])
    first = mobility.batch(rows=mobility.outputs.plan_steps(short, scenario="default", steps=1)).compute()["rows"]
    expected = first.collect()
    first.close()

    # A cost change first used after the saved step must not discard it.
    setup.modes[0] = mobility.CarMode(
        zones, generalized_cost_parameters=mobility.GeneralizedCostParameters(
            cost_of_distance=mobility.ParameterValue.by_step({1: 0.1, 3: 0.3}),
        ),
    )
    setup.parameters.run.n_steps = 2
    extended = _test_model(setup, scenarios=["default", "project"])
    batch = mobility.batch(rows=mobility.outputs.plan_steps(extended, scenario="default", steps=1))
    if record_events:
        pool = extended._coordinator.pool_for_replication(0)
        manifest_path = pool._checkpoint_manifest_path(1)
        manifest = json.loads(manifest_path.read_text())
        with pool._using_checkpoint_locations(manifest, 1):
            for run in pool.runs.values():
                event = run.iteration_state_assets[0].transition_events_asset
                assert not event.is_update_needed(), (event.cache_path, event.cache_path.exists(), event.inputs_hash, event.get_cached_hash())
    assert batch.explain()["pooled_runs"][0]["resume_step"] == 1
    result = batch.compute()["rows"]
    try:
        assert_frame_equal(result.collect(), expected)
    finally:
        result.close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_failed_checkpoint_replacement_preserves_previous_cohort(test_data, monkeypatch, tmp_path):
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, n_steps=1)
    setup.parameters.outputs.checkpoint_each_step = True
    original = _test_run(_test_model(setup, scenarios=["default", "project"]), scenario="default")
    original._execute()
    pool = original.pooled_run
    manifest_path = pool._checkpoint_manifest_path(1)
    manifest = manifest_path.read_bytes()
    state_paths = [path for run in pool.runs.values()
                   for asset in run.iterations.iteration(1).checkpoint_assets().values()
                   for path in ([asset.cache_path] if isinstance(asset.cache_path, Path)
                                else asset.cache_path.values())]
    old_files = {path: path.read_bytes() for path in state_paths}

    replacement = _test_run(_test_model(setup, scenarios=["default", "project"]), scenario="default")
    monkeypatch.setattr(replacement.pooled_run, "_find_checkpoint_resume", lambda **kwargs: 0)
    monkeypatch.setattr(replacement.pooled_run, "_write_checkpoint_manifest",
                        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("publication failed")))
    with pytest.raises(RuntimeError, match="publication failed"):
        replacement._execute()
    assert manifest_path.read_bytes() == manifest
    assert all(path.read_bytes() == content for path, content in old_files.items())
    restored = _test_run(_test_model(setup, scenarios=["default", "project"]), scenario="default")
    assert restored.pooled_run._prepare_checkpoint_resume() == 1


def test_unrequested_scenario_edit_during_checkpoint_cannot_publish(test_data, monkeypatch, tmp_path):
    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(run_inputs_hash=run_inputs_hash, is_weekday=is_weekday, base_folder=tmp_path)

    def write_road(path, end):
        path.write_text(json.dumps({
            "type": "FeatureCollection",
            "features": [{"type": "Feature", "properties": {},
                          "geometry": {"type": "LineString", "coordinates": [[1.25, 45.83], end]}}],
        }), encoding="utf-8")

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    baseline, project = tmp_path / "baseline.geojson", tmp_path / "project.geojson"
    write_road(baseline, [1.251, 45.831])
    write_road(project, [1.252, 45.832])
    setup = make_setup(test_data, n_steps=1)
    setup.parameters.outputs.checkpoint_each_step = True
    setup.modes[0].inputs["travel_costs"].inputs["speed_modifiers"].append(
        NewRoadModifier(mobility.ParameterValue.by_scenario(default=str(baseline), project=str(project)))
    )
    model = _test_model(setup, scenarios=["default", "project"])
    batch = mobility.batch(rows=mobility.outputs.plan_steps(model, scenario="default", steps=1))
    original_save = Run._save_checkpoint
    edited = []

    def edit_after_save(run, *args):
        original_save(run, *args)
        if not edited:
            write_road(project, [1.254, 45.834])
            edited.append(True)

    monkeypatch.setattr(Run, "_save_checkpoint", edit_after_save)
    with pytest.raises(RuntimeError, match="External input changed during execution"):
        batch.compute()
    assert edited and not list((tmp_path / "pooled-run-checkpoints").glob("*.json"))
    monkeypatch.setattr(Run, "_save_checkpoint", original_save)
    result = batch.compute()["rows"]
    try:
        assert result.collect().height > 0
    finally:
        result.close()


@pytest.mark.usefixtures("internal_asset_execution")
def test_cohort_checkpoint_continuation_preserves_random_path(test_data, monkeypatch, tmp_path):
    """Resume both scenarios together without changing candidates or RNG state."""
    record_events = True
    checkpoint_folder = tmp_path / "checkpoints"

    class IsolatedIterations(Iterations):
        def __init__(self, *, run_inputs_hash, is_weekday, base_folder):
            super().__init__(
                run_inputs_hash=run_inputs_hash, is_weekday=is_weekday,
                base_folder=checkpoint_folder,
            )

    monkeypatch.setattr("mobility.trips.group_day_trips.core.run.Iterations", IsolatedIterations)
    setup = make_setup(test_data, record_events=record_events)
    setup.parameters.outputs.checkpoint_each_step = True
    observed = []
    advance = PooledRunAsset._advance_pooled_run_step

    def record_step(coordinator, iteration, states, **kwargs):
        assets, next_states, search = advance(coordinator, iteration, states, **kwargs)
        observed.append((
            tuple(search["pool"].candidate_ids.iter_rows()),
            {key: (state.rng_state, state.current_plans.clone()) for key, state in next_states.items()},
        ))
        return assets, next_states, search

    monkeypatch.setattr(PooledRunAsset, "_advance_pooled_run_step", record_step)
    first = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    first_run = _test_run(first, "weekday")
    first_results = _test_results(first)
    first_metric = first_results.metrics.trip_count(by_variable="mode", steps="all")
    first_metric.cache_path = tmp_path / "first-metric.parquet"
    first_metric.hash_path = tmp_path / "first-metric.inputs-hash"
    baseline = resolve_for_test(first_metric)
    coordinator = first_run.pooled_run
    saved = [
        member.iterations.iteration(step).checkpoint_assets()["current_plans"].cache_path
        for member in coordinator.runs.values() for step in (1, 2)
    ]
    saved_times = [path.stat().st_mtime_ns for path in saved]
    assert coordinator._checkpoint_manifest_path(2).exists()

    resumed = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    resumed_run = _test_run(resumed, "weekday")
    assert resumed_run.pooled_run._prepare_checkpoint_resume() == 2
    assert all(asset.resume_checkpoint_loader is not None
               for member in resumed_run.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    resumed_metric = _test_results(resumed).metrics.trip_count(by_variable="mode", steps="all")
    resumed_metric.cache_path = tmp_path / "resumed-metric.parquet"
    resumed_metric.hash_path = tmp_path / "resumed-metric.inputs-hash"
    actual = resolve_for_test(resumed_metric)
    assert [path.stat().st_mtime_ns for path in saved] == saved_times
    assert all(asset._loaded_checkpoint for member in resumed_run.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    assert_frame_equal(actual, baseline, check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    final_only = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    final_run = _test_run(final_only, "weekday")
    final_metric = _test_results(final_only).metrics.trip_count(by_variable="mode", steps=2)
    final_metric.cache_path = tmp_path / "final-metric.parquet"
    final_metric.hash_path = tmp_path / "final-metric.inputs-hash"
    final_value = resolve_for_test(final_metric)
    assert_frame_equal(final_value, baseline.filter(pl.col("step") == 2),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    for member in final_run.pooled_run.runs.values():
        assert not member.iteration_state_assets[0]._loaded_checkpoint
        assert member.iteration_state_assets[1]._loaded_checkpoint
    # A resumed step loads its state directly; it does not regenerate the
    # shared candidate pool or call the normal step-advancement method.
    assert len(observed) == 2
    for step, (_, states) in enumerate(observed, start=1):
        for key, (rng, plans) in states.items():
            restored = resumed_run.pooled_run.runs[key].iterations.iteration(step).load_state()
            assert rng == restored.rng_state
            assert_frame_equal(plans.sort(plans.columns), restored.current_plans.sort(plans.columns),
                               check_exact=False, rel_tol=1e-12, abs_tol=1e-9)

    # A partially published step must be recomputed from the previous shared
    # checkpoint, even if another scenario's step-two files were saved.
    coordinator._checkpoint_manifest_path(2).unlink()
    next(iter(coordinator.runs.values())).iterations.iteration(2).checkpoint_assets()["current_plans"].hash_path.unlink()
    partial = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    partial_run = _test_run(partial, "weekday")
    partial_metric = _test_results(partial).metrics.trip_count(by_variable="mode", steps=2)
    partial_metric.cache_path = tmp_path / "partial-metric.parquet"
    partial_metric.hash_path = tmp_path / "partial-metric.inputs-hash"
    partial_value = resolve_for_test(partial_metric)
    assert_frame_equal(partial_value, baseline.filter(pl.col("step") == 2),
                       check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    assert all(member.iteration_state_assets[0]._loaded_checkpoint
               and not member.iteration_state_assets[1]._loaded_checkpoint
               for member in partial_run.pooled_run.runs.values())
    recomputed_ids, recomputed_states = observed.pop()
    assert recomputed_ids == observed[1][0]
    for key, (rng, plans) in recomputed_states.items():
        expected_rng, expected_plans = observed[1][1][key]
        assert rng == expected_rng
        assert_frame_equal(plans.sort(plans.columns), expected_plans.sort(expected_plans.columns),
                           check_exact=False, rel_tol=1e-12, abs_tol=1e-9)

    # A marker from this cohort cannot authorize a different scenario set.
    smaller = _test_run(_test_model(setup, "weekday", scenarios=["default"], replication=0), "weekday")
    assert smaller.pooled_run._prepare_checkpoint_resume() == 0
    assert all(asset.resume_checkpoint_loader is None for asset in smaller.iteration_state_assets)

    # Missing candidate or event files disable resume for every scenario.
    candidate_files = next(iter(coordinator.runs.values())).iterations.iteration(1).checkpoint_assets()["candidate_plan_steps"].cache_path
    membership_path = candidate_files["membership"]
    original_membership = membership_path.read_bytes()
    membership_path.unlink()
    missing_candidates = _test_run(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0), "weekday")
    assert missing_candidates.pooled_run._prepare_checkpoint_resume() == 0
    assert all(asset.resume_checkpoint_loader is None
               for member in missing_candidates.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    membership_path.write_bytes(original_membership)

    if record_events:
        event_path = next(iter(coordinator.runs.values())).iteration_state_assets[0].transition_events_asset.cache_path
        original_events = event_path.read_bytes()
        event_path.unlink()
        missing_events = _test_run(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0), "weekday")
        assert missing_events.pooled_run._prepare_checkpoint_resume() == 0
        assert all(asset.resume_checkpoint_loader is None
                   for member in missing_events.pooled_run.runs.values()
                   for asset in member.iteration_state_assets)
        event_path.write_bytes(original_events)

    # A missing file in one member must disable resume for the whole cohort.
    saved[0].unlink()
    incomplete = _test_run(_test_model(setup, "weekday", scenarios=["default", "project"], replication=0), "weekday")
    assert incomplete.pooled_run._prepare_checkpoint_resume() == 0
    assert all(asset.resume_checkpoint_loader is None
               for member in incomplete.pooled_run.runs.values()
               for asset in member.iteration_state_assets)
    assert all(path.exists() for path in saved[1:])

    # A one-step run can be extended only if its saved cohort state matches
    # the first step of the independently executed two-step run.
    checkpoint_folder = tmp_path / "extended-checkpoints"
    short_setup = make_setup(test_data, n_steps=1, record_events=record_events)
    short_setup.parameters.outputs.checkpoint_each_step = True
    short_run = _test_run(_test_model(short_setup,
        "weekday", scenarios=["default", "project"], replication=0
    ), "weekday")
    short_run._execute()
    extended = _test_model(setup, "weekday", scenarios=["default", "project"], replication=0)
    extended_run = _test_run(extended, "weekday")
    assert extended_run.pooled_run._prepare_checkpoint_resume() == 1
    assert all(member.iteration_state_assets[0].resume_checkpoint_loader is not None
               and member.iteration_state_assets[1].resume_checkpoint_loader is None
               for member in extended_run.pooled_run.runs.values())
    extended_metric = _test_results(extended).metrics.trip_count(by_variable="mode", steps="all")
    extended_metric.cache_path = tmp_path / "extended-metric.parquet"
    extended_metric.hash_path = tmp_path / "extended-metric.inputs-hash"
    extended_values = resolve_for_test(extended_metric)
    assert_frame_equal(extended_values, baseline, check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
    # The short run computes step 1, and the extended run restores step 1
    # before computing step 2. Neither resumed step regenerates candidates.
    assert len(observed) == 4
    for (ids, states), (other_ids, other_states) in zip(observed[:2], observed[2:]):
        assert ids == other_ids
        for key, (rng, plans) in states.items():
            other_rng, other_plans = other_states[key]
            assert rng == other_rng
            assert_frame_equal(plans.sort(plans.columns), other_plans.sort(other_plans.columns),
                               check_exact=False, rel_tol=1e-12, abs_tol=1e-9)
