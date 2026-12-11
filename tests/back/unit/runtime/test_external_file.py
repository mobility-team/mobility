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

    from mobility.outputs import Output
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
    model = SimpleNamespace(_coordinator=coordinator)
    batch = batch_module.Batch(result=Output("trip_count", model))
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

    from mobility.outputs import Output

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
    model = SimpleNamespace(_coordinator=coordinator)
    batch = batch_module.Batch(result=Output("trip_count", model))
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


def test_same_batch_rebinds_downstream_asset_after_source_edit(tmp_path):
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


def test_shared_inputs_are_checked_before_each_checkpoint_marker(tmp_path):
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    path = tmp_path / "other-scenario.gpkg"
    path.write_bytes(b"first")
    cohort = InMemoryAsset({"other_member": ExternalFile(path).bind_for_execution()})

    class Checkpoint(FileAsset):
        def __init__(self):
            super().__init__({"run_key": "cohort"}, tmp_path / "state.txt")

        def create_and_get_asset(self):
            self.cache_path.write_text("partial state", encoding="utf-8")
            path.write_bytes(b"changed contents")
            return self.cache_path

        def get_cached_asset(self):
            return self.cache_path

    checkpoint = Checkpoint()
    with asset_resolution_context() as resolver:
        with resolver.publication_dependencies([cohort]):
            with pytest.raises(RuntimeError, match="changed during execution"):
                checkpoint._get()
    assert not checkpoint.hash_path.exists()


def test_run_checks_the_complete_cohort_while_saving_a_checkpoint(tmp_path):
    from types import SimpleNamespace

    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.core.run import Run

    path = tmp_path / "other-scenario.gpkg"
    path.write_bytes(b"first")
    cohort = InMemoryAsset({"other_member": ExternalFile(path).bind_for_execution()})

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
    with pytest.raises(RuntimeError, match="changed during execution"):
        run._save_checkpoint(checkpoint, None, None)
    assert not asset.hash_path.exists()


def test_changed_cohort_source_cannot_publish_checkpoint_manifest(tmp_path):
    from types import SimpleNamespace
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.core.pooled_run_checkpoints import PooledRunCheckpoints

    path = tmp_path / "project.gpkg"
    path.write_bytes(b"first")
    source = ExternalFile(path).bind_for_execution()

    class Pool(InMemoryAsset, PooledRunCheckpoints):
        def __init__(self):
            super().__init__({"unselected_member_source": source})
            self.parameters = SimpleNamespace(outputs=SimpleNamespace(checkpoint_each_step=True))
            self._pooled_run_checkpoint_hash = "pool"

        def _checkpoint_manifest_path(self, iteration):
            return tmp_path / f"checkpoint-{iteration}.json"

        def create_and_get_asset(self):
            raise NotImplementedError

    pool = Pool()
    path.write_bytes(b"changed contents")
    with pytest.raises(RuntimeError, match="changed during execution"):
        pool._write_checkpoint_manifest(1)
    assert not pool._checkpoint_manifest_path(1).exists()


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
            self._pooled_run_checkpoint_hash = "pool"

        def _checkpoint_manifest_path(self, iteration):
            return tmp_path / "checkpoint.json"

    pool = Pool()
    with asset_resolution_context():
        pool._write_checkpoint_manifest(1, mnl_flows={0: pl.DataFrame({"value": [1]})})
    manifest = pool._checkpoint_manifest_path(1)
    previous = manifest.read_bytes()
    old_flow = Path(json.loads(previous)["mnl_flows"]["0"]["path"])
    path.write_bytes(b"changed contents")
    with asset_resolution_context(), pytest.raises(RuntimeError, match="changed during execution"):
        pool._write_checkpoint_manifest(1, mnl_flows={0: pl.DataFrame({"value": [2]})})
    assert manifest.read_bytes() == previous
    assert pl.read_parquet(old_flow)["value"].to_list() == [1]
    assert list(tmp_path.glob("checkpoint_mnl_*.parquet")) == [old_flow]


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
            iterations=SimpleNamespace(run_inputs_hash=identity),
        )

    selected = run("default", "a")
    unselected = run("project", "b")
    unselected.run_context = InMemoryAsset({"cost": InMemoryAsset({"source": source})})
    pool = PooledRunAsset({0: selected, 1: unselected})
    manifest = tmp_path / "checkpoint.json"
    monkeypatch.setattr(pool, "_checkpoint_manifest_path", lambda iteration: manifest)
    path.write_bytes(b"changed contents")
    with asset_resolution_context(), pytest.raises(RuntimeError, match="changed during execution"):
        pool._write_checkpoint_manifest(1)
    assert not manifest.exists()


def test_selected_files_are_discovered_from_cost_asset_graph(tmp_path):
    from mobility.runtime.assets.external_file import bound_sources
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.parameter_values import ParameterValue
    from mobility.transport.graphs.modified.modifiers.speed_modifier import NewRoadModifier
    from mobility.transport.costs.transport_costs import TransportCosts

    default = tmp_path / "default.gpkg"
    project = tmp_path / "project.gpkg"
    default.write_bytes(b"default")
    project.write_bytes(b"project")
    modifier = NewRoadModifier(ParameterValue.by_scenario(default=default, project=project))

    class Costs:
        modes = ()
        for_iterations = TransportCosts.for_iterations

        def for_iteration(self, iteration, scenario):
            return InMemoryAsset({"modifier": modifier.for_iteration(iteration, scenario)})

    costs = Costs().for_iterations(("default", "project"), (1, 2))
    sources = bound_sources(costs)
    assert len(costs) == 2
    assert {source.path for source in sources} == {default, project}
    assert all(source.snapshot is not None for source in sources)


def test_coordinator_replaces_pools_after_a_source_changes(tmp_path):
    from types import SimpleNamespace

    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.trips.group_day_trips.core.coordinator import GroupDayTripsCoordinator
    from mobility.transport.costs.transport_costs import TransportCosts

    path = tmp_path / "project.gpkg"
    path.write_bytes(b"first")
    declaration = ExternalFile(path)

    class Costs:
        for_iterations = TransportCosts.for_iterations

        def for_iteration(self, iteration, scenario):
            sources = [declaration.bind_for_execution()] if scenario == "project" else []
            return InMemoryAsset({"sources": sources})

    coordinator = object.__new__(GroupDayTripsCoordinator)
    coordinator.model = SimpleNamespace(
        modes=[SimpleNamespace(for_iteration=lambda *args: None)],
        _transport_costs=Costs(), expanded_scenarios=["default", "project"],
        parameters=SimpleNamespace(run=SimpleNamespace(n_steps=1)),
    )
    coordinator.validate = lambda: None
    coordinator.pools = {}
    coordinator._run_contexts = None
    coordinator._bound_input_identity = None
    with asset_binding_context():
        coordinator.bind_inputs()
    original = SimpleNamespace(runs={})
    coordinator.pools[0] = original
    coordinator._run_contexts = [object()]
    with asset_binding_context():
        coordinator.bind_inputs()
    assert coordinator.pools[0] is original
    path.write_bytes(b"a longer edit")
    with asset_binding_context():
        coordinator.bind_inputs()
    assert coordinator.pools == {}
    assert coordinator._run_contexts is None


def test_unselected_scenario_file_changes_every_replication_cohort(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from mobility.runtime.assets.context import asset_binding_context
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.scenarios import Scenario
    from mobility.transport.costs.transport_costs import TransportCosts
    from mobility.trips.group_day_trips.core import group_day_trips
    from mobility.trips.group_day_trips.core.parameters import GroupDayTripsParameters

    path = tmp_path / "project.gpkg"
    path.write_bytes(b"first")
    source = ExternalFile(path)

    class Costs:
        for_iterations = TransportCosts.for_iterations

        def for_iteration(self, iteration, scenario):
            inputs = {"source": source.bind_for_execution()} if scenario.name == "project" else {}
            return InMemoryAsset(inputs)

    class Run:
        def __init__(self, **kwargs):
            self.scenario = kwargs["scenario"]
            self.replication = kwargs["replication"]
            self.seed = kwargs["parameters"].run.seed
            self.shared_hash = kwargs["shared_search_inputs_hash"]

    class Pool:
        def __init__(self, runs):
            self.runs = runs

    monkeypatch.setattr(group_day_trips, "Run", Run)
    monkeypatch.setattr(group_day_trips, "PooledRunAsset", Pool)
    monkeypatch.setattr(group_day_trips, "SurveyPlanAssets", lambda **kwargs: object())
    parameters = GroupDayTripsParameters()
    parameters.run.n_steps = 1
    parameters.run.n_replications = 2
    mode = InMemoryAsset({"name": "car"})
    setup = SimpleNamespace(
        modes=[mode], activities=[], population=object(), surveys=[], _transport_costs=Costs(),
        _prepare_surveys=lambda population, surveys: surveys,
    )
    scenarios = [Scenario(name="default")._for_case(None, 0), Scenario(name="project")._for_case(None, 1)]

    def cohorts():
        with asset_binding_context():
            return [group_day_trips._build_pooled_run(
                setup, parameters, group_day_trips.DayType.WEEKDAY, scenarios, replication,
            ) for replication in (0, 1)]

    before = cohorts()
    path.write_bytes(b"changed project geometry")
    after = cohorts()
    for old_pool, new_pool in zip(before, after):
        assert list(old_pool.runs) == list(new_pool.runs) == [0, 1]
        assert old_pool.runs[0].seed == new_pool.runs[0].seed
        assert old_pool.runs[0].shared_hash != new_pool.runs[0].shared_hash
        assert new_pool.runs[0].shared_hash == new_pool.runs[1].shared_hash
