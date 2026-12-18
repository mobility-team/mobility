from pathlib import Path

import pytest

from mobility.runtime.assets.external_file import ExternalFile
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.resolver import asset_resolution_context


def test_source_versions_use_metadata_and_leave_declaration_unchanged(tmp_path, monkeypatch):
    path = tmp_path / "roads.gpkg"
    path.write_bytes(b"first")
    source = ExternalFile(path)
    original_identity = source.inputs_hash
    first = source.bind_for_execution()
    path.write_bytes(b"a longer edit")
    second = source.bind_for_execution()
    assert first.inputs_hash != second.inputs_hash
    assert source.inputs_hash == original_identity
    with pytest.raises(RuntimeError, match="changed during execution"):
        first.check_unchanged()
    with asset_resolution_context():
        assert second._get() == path


def test_source_batch_preview_is_read_only(tmp_path):
    import mobility

    path = tmp_path / "roads.gpkg"
    path.write_bytes(b"data")
    request = mobility.batch(source=mobility.outputs.asset(ExternalFile(path)))
    before = {item.relative_to(tmp_path) for item in tmp_path.rglob("*")}
    request.explain()
    assert {item.relative_to(tmp_path) for item in tmp_path.rglob("*")} == before
    assert request.compute()["source"] == path


def test_unresolved_preview_still_reports_known_changed_inputs(tmp_path, monkeypatch):
    import importlib
    from types import SimpleNamespace

    from mobility.outputs import ConfiguredOutput
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.assets.planning import PreviewRequiresExecution

    batch_module = importlib.import_module("mobility.batch")
    path = tmp_path / "roads.gpkg"
    path.write_bytes(b"first")
    original = ExternalFile(path).bind_for_execution()
    pool = InMemoryAsset({"source": original})

    def needs_execution():
        raise PreviewRequiresExecution("remote data is not available")

    coordinator = SimpleNamespace(pools={0: pool}, _run_contexts=None,
                                  _bound_input_identity=("old",), bind_inputs=needs_execution)
    from mobility.trips.group_day_trips.core.coordinator import GroupDayTripsCoordinator
    coordinator._bound_costs = None
    coordinator.snapshot_state = lambda: GroupDayTripsCoordinator.snapshot_state(coordinator)
    coordinator.restore_state = lambda state: GroupDayTripsCoordinator.restore_state(coordinator, state)
    coordinator.preview_replaced_pool = lambda state: GroupDayTripsCoordinator.preview_replaced_pool(coordinator, state)
    coordinator.preview_existing_pools = lambda state: GroupDayTripsCoordinator.preview_existing_pools(coordinator, state)
    model = SimpleNamespace(_coordinator=coordinator)
    batch = batch_module.Batch(result=ConfiguredOutput("trip_count", model))
    batch._source_versions = {str(path): original.snapshot}
    monkeypatch.setattr(batch_module, "_conservative_preview", lambda outputs, reason: {"fallback_reason": reason})
    path.write_bytes(b"changed contents")
    preview = batch.explain()
    assert preview["external_sources"][0]["changed"] is True
    assert coordinator.pools == {0: pool}
    assert "remote data" in preview["fallback_reason"]


def test_failed_batch_restores_previous_pool_and_source_baseline(monkeypatch):
    import importlib
    from types import SimpleNamespace

    from mobility.outputs import ConfiguredOutput

    batch_module = importlib.import_module("mobility.batch")
    old_pool = object()
    old_contexts = [object()]
    coordinator = SimpleNamespace(pools={0: old_pool}, _run_contexts=old_contexts,
                                  _bound_input_identity=("old",))

    def bind_inputs():
        coordinator.pools.clear()
        coordinator.pools[0] = object()
        coordinator._run_contexts = None
        coordinator._bound_input_identity = ("new",)
        return ()

    coordinator.bind_inputs = bind_inputs
    from mobility.trips.group_day_trips.core.coordinator import GroupDayTripsCoordinator
    coordinator._bound_costs = None
    coordinator.snapshot_state = lambda: GroupDayTripsCoordinator.snapshot_state(coordinator)
    coordinator.restore_state = lambda state: GroupDayTripsCoordinator.restore_state(coordinator, state)
    coordinator.preview_replaced_pool = lambda state: GroupDayTripsCoordinator.preview_replaced_pool(coordinator, state)
    coordinator.preview_existing_pools = lambda state: GroupDayTripsCoordinator.preview_existing_pools(coordinator, state)
    model = SimpleNamespace(_coordinator=coordinator)
    batch = batch_module.Batch(result=ConfiguredOutput("trip_count", model))
    batch._source_versions = {"input": "old"}

    def fail(*args, **kwargs):
        raise RuntimeError("planning failed")

    monkeypatch.setattr(batch_module, "build_execution_plan", fail)
    with pytest.raises(RuntimeError, match="planning failed"):
        batch.compute()
    assert coordinator.pools == {0: old_pool}
    assert coordinator._run_contexts is old_contexts
    assert coordinator._bound_input_identity == ("old",)
    assert batch._source_versions == {"input": "old"}


def test_same_batch_refreshes_downstream_asset_after_source_edit(tmp_path):
    import mobility

    path = tmp_path / "input.txt"
    path.write_text("first", encoding="utf-8")
    builds = []
    fail = [False]

    class Prepared(FileAsset):
        def __init__(self, source):
            super().__init__({"source": source}, tmp_path / "prepared.txt")
            self.source_alias = source

        def create_and_get_asset(self):
            if fail[0]:
                raise RuntimeError("build failed")
            builds.append(self.cache_path)
            assert self.source_alias is self.source
            text = self.source_alias._get().read_text(encoding="utf-8")
            self.cache_path.write_text(text, encoding="utf-8")
            return text

        def get_cached_asset(self):
            return self.cache_path.read_text(encoding="utf-8")

    source = ExternalFile(path)
    asset = Prepared(source)
    original_hash, original_path = asset.inputs_hash, asset.cache_path
    batch = mobility.batch(value=mobility.outputs.asset(asset))
    assert batch.compute()["value"] == "first"
    path.write_text("second version", encoding="utf-8")
    before_preview = set(tmp_path.rglob("*"))
    preview = batch.explain()
    assert preview["external_sources"][0]["changed"] is True
    assert set(tmp_path.rglob("*")) == before_preview
    fresh_preview = mobility.batch(value=mobility.outputs.asset(asset)).explain()
    assert "changed" not in fresh_preview["external_sources"][0]
    fail[0] = True
    with pytest.raises(RuntimeError, match="build failed"):
        batch.compute()
    assert batch.explain()["external_sources"][0]["changed"] is True
    fail[0] = False
    assert batch.compute()["value"] == "second version"
    assert batch.explain()["external_sources"][0]["changed"] is False
    assert batch.compute()["value"] == "second version"
    assert len(builds) == 2 and builds[0] != builds[1]
    assert (asset.inputs_hash, asset.cache_path) == (original_hash, original_path)


def test_source_versions_in_cache_markers_invalidate_shared_graph(tmp_path):
    import os
    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.assets.resolver import asset_resolution_context

    path = tmp_path / "source.txt"
    path.write_text("old", encoding="utf-8")
    original_stat = path.stat()
    builds = []

    class ReadSource(InMemoryAsset):
        def create_and_get_asset(self):
            return self.source._get().read_text(encoding="utf-8")

    class CachedText(FileAsset):
        def __init__(self, dependency, name):
            super().__init__({"dependency": dependency}, tmp_path / name)

        def create_and_get_asset(self):
            value = self.dependency._get()
            self.cache_path.write_text(value, encoding="utf-8")
            builds.append(self.cache_path)
            return value

        def get_cached_asset(self):
            return self.cache_path.read_text(encoding="utf-8")

    prepared = CachedText(ReadSource({"source": ExternalFile(path)}), "prepared.txt")
    first, second = CachedText(prepared, "first.txt"), CachedText(prepared, "second.txt")

    def compute(*assets):
        with asset_binding_context(), asset_resolution_context():
            return [asset._get() for asset in assets]

    assert compute(first, second) == ["old", "old"]
    assert compute(first, second) == ["old", "old"]
    assert len(builds) == 3
    path.write_text("new content", encoding="utf-8")
    assert compute(first) == ["new content"]
    assert compute(second) == ["new content"]
    assert compute(first, second) == ["new content", "new content"]
    assert len(builds) == 6
    path.write_text("old", encoding="utf-8")
    os.utime(path, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
    assert compute(first, second) == ["old", "old"]
    assert len(builds) == 6

    original_build = first.create_and_get_asset

    def edit_during_build():
        value = original_build()
        path.write_text("edited during build", encoding="utf-8")
        return value

    with asset_binding_context():
        first.hash_path.unlink()
    first.create_and_get_asset = edit_during_build
    with pytest.raises(RuntimeError, match="External input changed during execution"):
        compute(first)
    with asset_binding_context():
        assert not first.hash_path.exists()


def test_dependency_versions_visit_shared_dependencies_once(tmp_path, monkeypatch):
    from mobility.runtime.assets import graph
    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    path = tmp_path / "source.txt"
    path.write_text("source", encoding="utf-8")
    source = ExternalFile(path)
    shared = InMemoryAsset({"source": source})
    first = InMemoryAsset({"shared": shared, "name": "first"})
    second = InMemoryAsset({"shared": shared, "name": "second"})
    original = graph.iter_asset_dependencies
    visits = []

    def count(value, **kwargs):
        if value is source:
            visits.append(value)
        yield from original(value, **kwargs)

    monkeypatch.setattr(graph, "iter_asset_dependencies", count)
    with asset_binding_context():
        first_version = graph.effective_inputs_hash(first)
        assert graph.effective_inputs_hash(second) != first_version
        assert graph.effective_inputs_hash(first) == first_version
    assert len(visits) == 1
    visits.clear()
    with asset_binding_context():
        assert graph.live_dependencies((first,)) == (source,)
        assert graph.live_dependencies((second,)) == (source,)
        assert graph.live_dependencies((first,)) == (source,)
    assert len(visits) == 1


def test_dependency_caches_do_not_keep_transient_assets_alive():
    import gc
    import weakref
    from mobility.runtime.assets import graph
    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    with asset_binding_context():
        asset = InMemoryAsset({"name": "temporary"})
        reference = weakref.ref(asset)
        graph.effective_inputs_hash(asset)
        graph.live_dependencies((asset,))
        del asset
        gc.collect()
        assert reference() is None


def test_cache_versions_also_work_for_non_file_inputs(tmp_path):
    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.assets.input_hashing import hash_inputs
    from mobility.runtime.assets.resolver import asset_resolution_context

    class ChangingInput(InMemoryAsset):
        def __init__(self):
            super().__init__({"name": "changing input"})
            self.current = "old"

        def effective_inputs_hash(self):
            return hash_inputs({"current": self.current})

        def create_and_get_asset(self):
            return self.current

    class CachedValue(FileAsset):
        def __init__(self, dependency):
            super().__init__({"dependency": dependency}, tmp_path / "value.txt")

        def create_and_get_asset(self):
            value = self.dependency._get()
            self.cache_path.write_text(value, encoding="utf-8")
            return value

        def get_cached_asset(self):
            return self.cache_path.read_text(encoding="utf-8")

    dependency = ChangingInput()
    asset = CachedValue(dependency)
    with asset_binding_context(), asset_resolution_context():
        assert asset._get() == "old"
    dependency.current = "new"
    with asset_binding_context(), asset_resolution_context():
        assert asset._get() == "new"


def test_dependency_versions_preserve_positions_in_nested_inputs():
    from mobility.runtime.assets.graph import effective_inputs_hash
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.assets.input_hashing import hash_inputs

    class ChangingInput(InMemoryAsset):
        def __init__(self, value):
            super().__init__({"name": "same declaration"})
            self.current = value

        def effective_inputs_hash(self):
            return hash_inputs({"current": self.current})

    first, second = ChangingInput("first"), ChangingInput("second")
    left = InMemoryAsset({"nested": {"a": first, "b": second}})
    right = InMemoryAsset({"nested": {"b": first, "a": second}})
    assert left.inputs_hash == right.inputs_hash
    assert effective_inputs_hash(left) != effective_inputs_hash(right)


def test_dependency_version_matches_new_asset_with_selected_source(tmp_path):
    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.graph import asset_graph_key, effective_inputs_hash
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    path = tmp_path / "source.txt"
    path.write_text("source", encoding="utf-8")
    source = ExternalFile(path)
    original = InMemoryAsset({"source": source})
    with asset_binding_context():
        selected = InMemoryAsset({"source": source.bind_for_execution()})
        assert effective_inputs_hash(original) == selected.inputs_hash
        assert asset_graph_key(original) == asset_graph_key(selected)


def test_equivalent_selected_dependencies_share_one_cached_file(tmp_path):
    from mobility.runtime.assets.context import asset_binding_context

    path = tmp_path / "source.txt"
    path.write_text("source", encoding="utf-8")
    source = ExternalFile(path)
    builds = []

    class CachedText(FileAsset):
        def __init__(self, dependency):
            super().__init__({"source": dependency}, tmp_path / "result.txt")

        def create_and_get_asset(self):
            builds.append(self.cache_path)
            self.cache_path.write_text(self.source._get().read_text(encoding="utf-8"), encoding="utf-8")
            return self.cache_path

        def get_cached_asset(self):
            return self.cache_path

    declared = CachedText(source)
    with asset_binding_context(), asset_resolution_context():
        selected = CachedText(source.bind_for_execution())
        assert declared._get() == selected._get()
    assert len(builds) == 1


def test_dependency_versions_are_checked_in_a_fresh_process(tmp_path):
    import subprocess
    import sys

    path = tmp_path / "source.txt"
    path.write_text("old", encoding="utf-8")
    script = tmp_path / "read_source.py"
    script.write_text('''
import pathlib
import sys
from mobility.runtime.assets.context import asset_binding_context
from mobility.runtime.assets.external_file import ExternalFile
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.resolver import asset_resolution_context

folder = pathlib.Path(sys.argv[1])
class CachedText(FileAsset):
    def __init__(self):
        super().__init__({"source": ExternalFile(folder / "source.txt")}, folder / "cached.txt")
    def create_and_get_asset(self):
        result = self.source._get().read_text(encoding="utf-8")
        self.cache_path.write_text(result, encoding="utf-8")
        (folder / "builds.txt").open("a", encoding="utf-8").write("x")
        return result
    def get_cached_asset(self):
        return self.cache_path.read_text(encoding="utf-8")

with asset_binding_context(), asset_resolution_context():
    (folder / "result.txt").write_text(CachedText()._get(), encoding="utf-8")
''', encoding="utf-8")

    def compute():
        subprocess.run([sys.executable, str(script), str(tmp_path)], check=True, capture_output=True)
        return (tmp_path / "result.txt").read_text(encoding="utf-8")

    assert compute() == "old"
    path.write_text("new content", encoding="utf-8")
    assert compute() == "new content"
    assert compute() == "new content"
    assert (tmp_path / "builds.txt").read_text(encoding="utf-8") == "xx"


@pytest.mark.parametrize("custom_path", [False, True])
def test_previous_returned_path_survives_source_edit(tmp_path, custom_path):
    import mobility

    source_path = tmp_path / "source.txt"
    source_path.write_text("old", encoding="utf-8")

    class CachedPath(FileAsset):
        def __init__(self):
            super().__init__({"source": ExternalFile(source_path)}, tmp_path / "output.txt")

        def create_and_get_asset(self):
            self.cache_path.write_text(self.source._get().read_text(encoding="utf-8"), encoding="utf-8")
            return self.cache_path

        def get_cached_asset(self):
            return self.cache_path

    asset = CachedPath()
    if custom_path:
        asset.cache_path = tmp_path / "custom-output.txt"
        asset.hash_path = tmp_path / "custom-output.inputs-hash"
    batch = mobility.batch(output=mobility.outputs.asset(asset))
    old = batch.compute()["output"]
    assert not asset.is_update_needed()
    source_path.write_text("new content", encoding="utf-8")
    new = batch.compute()["output"]
    assert new.read_text(encoding="utf-8") == "new content"
    assert old.read_text(encoding="utf-8") == "old"
    asset.remove()
    assert not new.exists()


def test_overlapping_source_versions_do_not_overwrite_each_other(tmp_path):
    import threading
    import mobility

    path = tmp_path / "source.txt"
    path.write_text("old", encoding="utf-8")
    ready = threading.Event()
    release = threading.Event()
    errors = []

    class CachedPath(FileAsset):
        def __init__(self):
            super().__init__({"source": ExternalFile(path)}, tmp_path / "output.txt")

        def create_and_get_asset(self):
            value = self.source._get().read_text(encoding="utf-8")
            if threading.current_thread().name == "old-build":
                ready.set()
                assert release.wait(10)
            self.cache_path.write_text(value, encoding="utf-8")
            return self.cache_path

        def get_cached_asset(self):
            return self.cache_path

    batch = mobility.batch(output=mobility.outputs.asset(CachedPath()))

    def build_old():
        try:
            batch.compute()
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=build_old, name="old-build")
    thread.start()
    try:
        assert ready.wait(10)
        path.write_text("new content", encoding="utf-8")
        new = batch.compute()["output"]
    finally:
        release.set()
        thread.join(10)
    assert not thread.is_alive()
    assert len(errors) == 1 and "changed during execution" in str(errors[0])
    assert new.read_text(encoding="utf-8") == "new content"


def test_transport_costs_use_updated_inputs_after_a_file_edit(tmp_path):
    import mobility
    import polars as pl
    from pydantic import BaseModel

    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.transport.costs.transport_costs import TransportCosts

    path = tmp_path / "cost.txt"
    path.write_text("1", encoding="utf-8")

    class Parameters(BaseModel):
        name: str = "car"
        multimodal: bool = False
        ghg_intensity: float = 0.0

    class GeneralizedCost(InMemoryAsset):
        def _resolve(self, resolver, *args, **kwargs):
            value = float(self.inputs["source"]._get().read_text(encoding="utf-8"))
            return pl.DataFrame({"from": [1], "to": [2], "mode": ["car"],
                                 "cost": [value], "distance": [1.0], "time": [1.0]})

    cost = GeneralizedCost({"source": ExternalFile(path).bind_for_execution()})
    mode = InMemoryAsset({"parameters": Parameters(), "generalized_cost": cost})
    costs = TransportCosts([mode])
    batch = mobility.batch(costs=mobility.outputs.asset(costs))
    assert batch.compute()["costs"]["cost"].to_list() == [1.0]
    path.write_text("20", encoding="utf-8")
    assert batch.compute()["costs"]["cost"].to_list() == [20.0]


def test_coordinator_selects_one_ordered_cost_schedule():
    from pydantic import BaseModel
    from types import SimpleNamespace

    from mobility.runtime.assets.context import asset_binding_context, current_bindings
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.transport.costs.transport_costs import TransportCosts
    from mobility.trips.group_day_trips.core.coordinator import GroupDayTripsCoordinator

    class Parameters(BaseModel):
        name: str = "car"

    class Mode(InMemoryAsset):
        def __init__(self):
            super().__init__({"parameters": Parameters(), "generalized_cost": InMemoryAsset({"value": 1})})
            self.calls = []

        def for_iteration(self, iteration, scenario=None):
            self.calls.append((scenario, iteration))
            return self

    mode = Mode()
    scenarios = [SimpleNamespace(scenario_id=0), SimpleNamespace(scenario_id=1)]
    model = SimpleNamespace(modes=[mode], _transport_costs=TransportCosts([mode]),
                            expanded_scenarios=scenarios, parameters=SimpleNamespace(run=SimpleNamespace(n_steps=2)))
    coordinator = object.__new__(GroupDayTripsCoordinator)
    coordinator.model = model
    coordinator.validate = lambda: None
    coordinator._bound_input_identity = None
    coordinator.pools = {}
    with asset_binding_context():
        coordinator.bind_inputs()
        schedules = current_bindings.get()[("group_day_trips_cost_schedules", id(model))]
        assert all(cost is schedules[0][0] for schedule in schedules.values() for cost in schedule)
    assert mode.calls == [(scenario, step) for scenario in scenarios for step in (1, 2, 3)]


def test_coordinator_keeps_modes_with_the_same_generalized_cost():
    from pydantic import BaseModel
    from types import SimpleNamespace

    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.transport.costs.transport_costs import TransportCosts
    from mobility.trips.group_day_trips.core.coordinator import GroupDayTripsCoordinator

    class Parameters(BaseModel):
        name: str = "car"
        occupancy: int = 1

    shared_cost = InMemoryAsset({"value": 1})
    first = InMemoryAsset({"parameters": Parameters(occupancy=1), "generalized_cost": shared_cost})
    second = InMemoryAsset({"parameters": Parameters(occupancy=2), "generalized_cost": shared_cost})

    class Mode(InMemoryAsset):
        def for_iteration(self, iteration, scenario=None):
            return first if iteration == 1 else second

    mode = Mode({"parameters": Parameters(), "generalized_cost": shared_cost})
    model = SimpleNamespace(modes=[mode], _transport_costs=TransportCosts([mode]),
                            expanded_scenarios=[SimpleNamespace(scenario_id=0)],
                            parameters=SimpleNamespace(run=SimpleNamespace(n_steps=1)))
    coordinator = object.__new__(GroupDayTripsCoordinator)
    coordinator.model = model
    coordinator.validate = lambda: None
    coordinator._bound_input_identity = None
    coordinator.pools = {}
    inputs = coordinator.bind_inputs()
    assert len(inputs) == 2
    assert inputs[0].inputs_hash == inputs[1].inputs_hash
    assert [cost.modes[0] for cost in inputs] == [first, second]


def test_initial_source_checks_are_shared_but_publication_check_is_fresh(tmp_path, monkeypatch):
    from mobility.runtime.assets.context import asset_binding_context

    path = tmp_path / "roads.gpkg"
    path.write_bytes(b"data")
    calls = []
    original = ExternalFile._metadata

    def metadata(source):
        calls.append(source.path)
        return original(source)

    monkeypatch.setattr(ExternalFile, "_metadata", metadata)
    with asset_binding_context():
        first = ExternalFile(path).bind_for_execution()
        second = ExternalFile(path).bind_for_execution()
        assert first is second
        assert len(calls) == 1
        first.check_unchanged()
        assert len(calls) == 2


def test_publication_rechecks_sources_even_when_graph_walk_is_cached(tmp_path, monkeypatch):
    import mobility.runtime.assets.resolver as resolver_module
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    path = tmp_path / "roads.gpkg"
    path.write_bytes(b"first")
    asset = InMemoryAsset({"source": ExternalFile(path).bind_for_execution()})
    walks = []
    original = resolver_module.live_dependencies

    def walk(*args, **kwargs):
        walks.append(args[0])
        return original(*args, **kwargs)

    monkeypatch.setattr(resolver_module, "live_dependencies", walk)
    with asset_resolution_context() as resolver:
        resolver.validate_dependencies(asset)
        path.write_bytes(b"changed contents")
        with pytest.raises(RuntimeError, match="changed during execution"):
            resolver.validate_dependencies(asset)
    assert len(walks) == 1


def test_lazy_run_context_validates_inputs_without_building_unused_work(tmp_path):
    import mobility
    from mobility.runtime.assets.graph import build_asset_graph
    from mobility.trips.group_day_trips.core.run import RunContext

    path = tmp_path / "input.txt"
    path.write_text("first", encoding="utf-8")
    source = ExternalFile(path)

    class Unused(FileAsset):
        def __init__(self):
            super().__init__({"source": source}, tmp_path / "unused.txt")

        def create_and_get_asset(self):
            pytest.fail("an unused input was built")

        def get_cached_asset(self):
            return self.cache_path

    class Result(FileAsset):
        def __init__(self):
            super().__init__({"context": RunContext({"possible_work": Unused()})}, tmp_path / "result.txt")

        def create_and_get_asset(self):
            self.cache_path.write_text("result", encoding="utf-8")
            return "result"

        def get_cached_asset(self):
            return self.cache_path.read_text(encoding="utf-8")

    result = Result()
    assert any(isinstance(node, ExternalFile) for node in build_asset_graph(result, include_node_data=False))
    assert mobility.batch(value=mobility.outputs.asset(result)).compute()["value"] == "result"


def test_managed_snapshot_reuses_verified_metadata_and_rechecks_edits(tmp_path):
    import hashlib
    import os

    from mobility.runtime.assets.planning import PreviewRequiresExecution, asset_planning_context
    from mobility.runtime.assets.verified_file import VerifiedFile

    path = tmp_path / "snapshot.sqlite"
    path.write_bytes(b"first")
    checks = []

    def checksum():
        checks.append(path)
        return hashlib.sha256(path.read_bytes()).hexdigest()

    first = VerifiedFile.managed_snapshot(path).identify(checksum)
    assert VerifiedFile.managed_snapshot(path).identify(checksum) == first
    assert len(checks) == 1
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
    with asset_planning_context(), pytest.raises(PreviewRequiresExecution):
        VerifiedFile.managed_snapshot(path).identify(checksum)
    assert len(checks) == 1
    assert VerifiedFile.managed_snapshot(path).identify(checksum) == first
    assert len(checks) == 2
    path.write_bytes(b"different snapshot")
    second = VerifiedFile.managed_snapshot(path).identify(checksum)
    assert second != first
    with pytest.raises(ValueError, match="pinned"):
        VerifiedFile.managed_snapshot(path, first).ensure_verified(checksum, lambda _: None)


def test_failed_verification_never_replaces_the_metadata_baseline(tmp_path, monkeypatch):
    import hashlib
    import json

    from mobility.runtime.assets.verified_file import VerifiedFile

    path = tmp_path / "feed.zip"
    path.write_bytes(b"first")
    checksum = hashlib.sha256(b"first").hexdigest()
    metadata = tmp_path / "feed.json"
    metadata.write_text(json.dumps({"sha256": checksum, "service_start_date": "2025-01-01"}), encoding="utf-8")
    original = metadata.read_bytes()
    verified = VerifiedFile(path, metadata, checksum)

    def change_during_verification():
        path.write_bytes(b"changed contents")
        return checksum

    with pytest.raises(RuntimeError, match="changed while"):
        verified.ensure_verified(change_during_verification, lambda _: None)
    assert metadata.read_bytes() == original

    path.write_bytes(b"first")
    def fail_replace(*args):
        raise OSError("publication failed")

    monkeypatch.setattr("mobility.runtime.assets.verified_file.os.replace", fail_replace)
    with pytest.raises(OSError, match="publication failed"):
        verified.ensure_verified(lambda: checksum, lambda _: None)
    assert metadata.read_bytes() == original
    assert sorted(item.name for item in tmp_path.iterdir()) == ["feed.json", "feed.zip"]


def test_shapefile_version_tracks_only_relevant_sidecars(tmp_path):
    path = tmp_path / "roads.shp"
    path.write_bytes(b"geometry")
    source = ExternalFile(path)
    first = source.bind_for_execution()
    (tmp_path / "other.dbf").write_bytes(b"unrelated")
    assert source.bind_for_execution().inputs_hash == first.inputs_hash
    sidecar = tmp_path / "roads.dbf"
    sidecar.write_bytes(b"attributes")
    second = source.bind_for_execution()
    assert second.inputs_hash != first.inputs_hash
    sidecar.unlink()
    assert source.bind_for_execution().inputs_hash == first.inputs_hash


def test_source_and_future_sidecars_are_protected_before_first_batch(tmp_path, monkeypatch):
    import subprocess
    import sys

    from mobility.runtime.project_cache import ProjectCache

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    source = tmp_path / "roads.shp"
    source.write_bytes(b"geometry")
    ExternalFile(source)
    sidecar = tmp_path / "roads.dbf"
    sidecar.write_bytes(b"attributes")
    unrelated = tmp_path / "other.dbf"
    unrelated.write_bytes(b"unrelated")
    subprocess.run(
        [sys.executable, "-c", "from mobility.runtime.project_cache import ProjectCache; ProjectCache().remove_untracked_files()"],
        check=True,
    )
    assert source.exists() and sidecar.exists()
    assert not unrelated.exists()
    ProjectCache().unprotect(source)
    ProjectCache().remove_untracked_files()
    assert not source.exists() and not sidecar.exists()


def test_cleanup_waits_for_a_source_declaration(tmp_path, monkeypatch):
    import threading
    from contextlib import contextmanager

    import mobility.runtime.project_cache as project_cache

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    cache = project_cache.ProjectCache()
    source = tmp_path / "roads.gpkg"
    source.write_bytes(b"data")
    acquired = threading.Event()
    release = threading.Event()
    cleanup_done = threading.Event()
    errors = []
    original_lock = project_cache._project_cleanup_lock

    @contextmanager
    def controlled_lock(folder):
        with original_lock(folder):
            if threading.current_thread().name == "declaration":
                acquired.set()
                assert release.wait(10)
            yield

    monkeypatch.setattr(project_cache, "_project_cleanup_lock", controlled_lock)

    def declare():
        try:
            ExternalFile(source)
        except BaseException as exc:
            errors.append(exc)

    def clean():
        try:
            cache.remove_untracked_files()
        except BaseException as exc:
            errors.append(exc)
        finally:
            cleanup_done.set()

    declaration = threading.Thread(target=declare, name="declaration")
    cleanup = threading.Thread(target=clean, name="cleanup")
    declaration.start()
    assert acquired.wait(10)
    cleanup.start()
    try:
        assert not cleanup_done.wait(0.2)
    finally:
        release.set()
        declaration.join(10)
        cleanup.join(10)
    assert not errors
    assert not declaration.is_alive() and not cleanup.is_alive()
    assert source.exists()


def test_preview_does_not_register_source_protection(tmp_path, monkeypatch):
    import sqlite3

    from mobility.runtime.assets.planning import asset_planning_context
    from mobility.runtime.project_cache import ProjectCache

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    cache = ProjectCache()
    database = tmp_path / ".mobility" / "cache.sqlite"
    with sqlite3.connect(database) as connection:
        before = connection.execute("SELECT COUNT(*) FROM protected_source_groups").fetchone()[0]
    with asset_planning_context():
        ExternalFile(tmp_path / "not-yet-declared.gpkg")
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM protected_source_groups").fetchone()[0] == before
    assert cache.protected_paths() == []


def test_geopackage_wal_is_rejected_without_touching_it(tmp_path):
    path = tmp_path / "roads.gpkg"
    path.write_bytes(b"database")
    wal = Path(str(path) + "-wal")
    wal.write_bytes(b"")
    with pytest.raises(ValueError, match="Save and close"):
        ExternalFile(path).bind_for_execution()
    assert wal.exists()


def test_committed_wal_changes_require_closing_geopackage(tmp_path):
    import sqlite3

    path = tmp_path / "roads.gpkg"
    connection = sqlite3.connect(path)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE changes (value TEXT)")
        connection.commit()
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        before = (path.stat().st_size, path.stat().st_mtime_ns)
        connection.execute("INSERT INTO changes VALUES ('edited')")
        connection.commit()
        assert (path.stat().st_size, path.stat().st_mtime_ns) == before
        with pytest.raises(ValueError, match="Save and close"):
            ExternalFile(path).bind_for_execution()
    finally:
        connection.close()
    assert ExternalFile(path).bind_for_execution().snapshot is not None


def test_missing_input_names_the_path(tmp_path):
    path = tmp_path / "missing.gpkg"
    with pytest.raises(FileNotFoundError, match="missing.gpkg"):
        ExternalFile(path).bind_for_execution()


def test_changed_source_cannot_publish_a_valid_cache_marker(tmp_path):
    path = tmp_path / "roads.gpkg"
    path.write_bytes(b"first")
    source = ExternalFile(path).bind_for_execution()

    class Prepared(FileAsset):
        def __init__(self, dependency, *, change):
            self.change = change
            super().__init__({"source": dependency}, tmp_path / "prepared.txt")

        def create_and_get_asset(self):
            self.cache_path.write_text("partial", encoding="utf-8")
            if self.change:
                path.write_bytes(b"changed contents")
            return "partial"

        def get_cached_asset(self):
            return self.cache_path.read_text(encoding="utf-8")

    prepared = Prepared(source, change=True)
    with asset_resolution_context(), pytest.raises(RuntimeError, match="changed during execution"):
        prepared._get()
    assert not prepared.hash_path.exists()
    assert prepared.is_update_needed()
    retry = Prepared(ExternalFile(path).bind_for_execution(), change=False)
    with asset_resolution_context():
        assert retry._get() == "partial"
    assert not retry.is_update_needed()


def test_run_checks_the_complete_cohort_while_saving_a_checkpoint(tmp_path):
    from types import SimpleNamespace

    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.core.pooled_run_checkpoints import PooledRunCheckpoints
    from mobility.trips.group_day_trips.core.run import Run

    path = tmp_path / "other-scenario.gpkg"
    path.write_bytes(b"first")
    class Pool(InMemoryAsset, PooledRunCheckpoints):
        def __init__(self):
            super().__init__({"other_member": ExternalFile(path).bind_for_execution()})
            self.parameters = SimpleNamespace(outputs=SimpleNamespace(checkpoint_each_step=True))
            self._checkpoint_hashes = {1: "pool"}
            self._checkpoint_stage = {"root": tmp_path, "members": {}}

        def _checkpoint_manifest_path(self, iteration):
            return tmp_path / "checkpoint.json"

    cohort = Pool()

    class CheckpointAsset(FileAsset):
        def __init__(self):
            super().__init__({"run_key": "member"}, tmp_path / "state.txt")

        def create_and_get_asset(self):
            self.cache_path.write_text("partial state", encoding="utf-8")
            path.write_bytes(b"changed contents")
            return self.cache_path

        def get_cached_asset(self):
            return self.cache_path

    asset = CheckpointAsset()
    run = object.__new__(Run)
    run.pooled_run = cohort
    checkpoint = SimpleNamespace(save_state=lambda state, rng: asset._get())
    with asset_binding_context(), asset_resolution_context():
        run._save_checkpoint(checkpoint, None, None)
        with pytest.raises(RuntimeError, match="changed during execution"):
            cohort._write_checkpoint_manifest(1)
    assert not cohort._checkpoint_manifest_path(1).exists()


def test_changed_source_preserves_a_previously_published_checkpoint(tmp_path):
    import json
    from types import SimpleNamespace

    import polars as pl
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.core.pooled_run_checkpoints import PooledRunCheckpoints

    path = tmp_path / "project.gpkg"
    path.write_bytes(b"first")
    source = ExternalFile(path).bind_for_execution()

    class Pool(InMemoryAsset, PooledRunCheckpoints):
        def __init__(self):
            super().__init__({"source": source})
            self.parameters = SimpleNamespace(outputs=SimpleNamespace(checkpoint_each_step=True))
            self._checkpoint_hashes = {1: "pool"}

        def _checkpoint_manifest_path(self, iteration):
            return tmp_path / "checkpoint.json"

    pool = Pool()
    first_stage = tmp_path / "first"
    first_stage.mkdir()
    pool._checkpoint_stage = {"root": first_stage, "members": {}}
    with asset_resolution_context():
        pool._write_checkpoint_manifest(1, mnl_flows={0: pl.DataFrame({"value": [1]})})
    manifest = pool._checkpoint_manifest_path(1)
    previous = manifest.read_bytes()
    old_flow = Path(json.loads(previous)["mnl_flows"]["0"]["path"])
    path.write_bytes(b"changed contents")
    second_stage = tmp_path / "second"
    second_stage.mkdir()
    pool._checkpoint_stage = {"root": second_stage, "members": {}}
    with asset_resolution_context(), pytest.raises(RuntimeError, match="changed during execution"):
        pool._write_checkpoint_manifest(1, mnl_flows={0: pl.DataFrame({"value": [2]})})
    assert manifest.read_bytes() == previous
    assert pl.read_parquet(old_flow)["value"].to_list() == [1]
    assert list(first_stage.glob("checkpoint_mnl_*.parquet")) == [old_flow]
    assert not list(second_stage.iterdir())


def test_staged_checkpoint_checks_cohort_at_publication(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.core.pooled_run_checkpoints import PooledRunCheckpoints
    from mobility.trips.group_day_trips.core.run import Run

    path = tmp_path / "source.txt"
    path.write_text("source", encoding="utf-8")
    source = ExternalFile(path).bind_for_execution()
    calls = []
    original_metadata = ExternalFile._metadata

    def metadata(item):
        calls.append(item.path)
        return original_metadata(item)

    monkeypatch.setattr(ExternalFile, "_metadata", metadata)

    class Pool(InMemoryAsset, PooledRunCheckpoints):
        def __init__(self):
            super().__init__({"source": source})
            self.parameters = SimpleNamespace(outputs=SimpleNamespace(checkpoint_each_step=True))
            self._checkpoint_hashes = {1: "pool"}
            self._checkpoint_stage = {"root": tmp_path, "members": {}}

        def _checkpoint_manifest_path(self, iteration):
            return tmp_path / "checkpoint.json"

    class StateFile(FileAsset):
        def __init__(self, number):
            super().__init__({"number": number}, tmp_path / f"state-{number}.txt")

        def create_and_get_asset(self):
            self.cache_path.write_text("state", encoding="utf-8")
            return self.cache_path

        def get_cached_asset(self):
            return self.cache_path

    pool = Pool()
    run = object.__new__(Run)
    run.pooled_run = pool
    checkpoint = SimpleNamespace(save_state=lambda state, rng: [StateFile(i)._get() for i in range(3)])
    with asset_binding_context(), asset_resolution_context():
        run._save_checkpoint(checkpoint, None, None)
        pool._write_checkpoint_manifest(1)
    assert len(calls) == 3


def test_real_pool_checks_sources_of_unselected_members(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.core.pooled_run import PooledRunAsset

    path = tmp_path / "other-scenario.gpkg"
    path.write_bytes(b"first")
    source = ExternalFile(path).bind_for_execution()
    parameters = SimpleNamespace(
        outputs=SimpleNamespace(checkpoint_each_step=True),
        adaptive_search={}, run=SimpleNamespace(n_steps=1),
    )
    def run(scenario, identity):
        return SimpleNamespace(
            replication=0, scenario=scenario, sensitivity_case_id="base",
            parameters=parameters, run_context=InMemoryAsset({"identity": identity}),
            iterations=SimpleNamespace(run_inputs_hash=identity, checkpoint_hash_for_step=lambda step: identity),
        )

    selected = run("default", "a")
    unselected = run("project", "b")
    unselected.run_context = InMemoryAsset({"cost": InMemoryAsset({"source": source})})
    pool = PooledRunAsset({0: selected, 1: unselected})
    manifest = tmp_path / "checkpoint.json"
    monkeypatch.setattr(pool, "_checkpoint_manifest_path", lambda iteration: manifest)
    stage = tmp_path / "stage"
    stage.mkdir()
    pool._checkpoint_stage = {"root": stage, "members": {}}
    path.write_bytes(b"changed contents")
    with pytest.raises(RuntimeError, match="changed during execution"):
        pool._write_checkpoint_manifest(1)
    assert not manifest.exists()


def test_selected_files_are_discovered_from_cost_asset_graph(tmp_path):
    from mobility.runtime.assets.external_file import bound_sources
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.parameter_values import ParameterValue
    from mobility.transport.graphs.modified.modifiers.speed_modifier import NewRoadModifier

    default = tmp_path / "default.gpkg"
    project = tmp_path / "project.gpkg"
    default.write_bytes(b"default")
    project.write_bytes(b"project")
    modifier = NewRoadModifier(ParameterValue.by_scenario(default=default, project=project))

    class Costs:
        modes = ()
        def for_iteration(self, iteration, scenario):
            return InMemoryAsset({"modifier": modifier.for_iteration(iteration, scenario)})

    costs = [Costs().for_iteration(step, scenario) for scenario in ("default", "project") for step in (1, 2)]
    sources = bound_sources(costs)
    assert len(sources) == 2
    assert {source.path for source in sources} == {default, project}
    assert all(source.snapshot is not None for source in sources)
