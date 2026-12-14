from batch_test_support import resolve_for_test
import polars as pl
import pytest

from mobility.runtime.assets.cache_policy import CachePolicy
from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.graph import asset_graph_key
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.resolver import asset_resolution_context
from mobility.runtime.temporary import TemporaryDiskLimitExceeded, managed_temporary_disk_usage


class _CountingFileAsset(FileAsset):
    create_calls = []
    status_checks = {}

    def __init__(self, *, name, cache_folder, child=None):
        self.name = name
        inputs = {"name": name, "child": child}
        super().__init__(inputs, cache_folder / f"{name}.txt")

    def is_update_needed(self):
        _CountingFileAsset.status_checks[self.name] = (
            _CountingFileAsset.status_checks.get(self.name, 0) + 1
        )
        return super().is_update_needed()

    def get_cached_asset(self):
        return self.cache_path.read_text(encoding="utf-8")

    def create_and_get_asset(self):
        _CountingFileAsset.create_calls.append(self.name)
        value = f"created-{self.name}"
        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        self.cache_path.write_text(value, encoding="utf-8")
        return value


class _NestedReadAsset(_CountingFileAsset):
    def create_and_get_asset(self):
        resolve_for_test(self.inputs["child"])
        resolve_for_test(self.inputs["child"])
        return super().create_and_get_asset()


class _ArgumentAsset(FileAsset):
    def __init__(self, *, cache_folder):
        super().__init__({"name": "argument"}, cache_folder / "argument.txt")

    def get_cached_asset(self, token=None):
        return f"cached-{token}-{self.cache_path.read_text(encoding='utf-8')}"

    def create_and_get_asset(self, token=None):
        self.cache_path.write_text(str(token), encoding="utf-8")
        return f"created-{token}"


def _reset_counts():
    _CountingFileAsset.create_calls = []
    _CountingFileAsset.status_checks = {}


def _mark_cached(asset):
    asset.create_and_get_asset()
    asset.update_hash(asset.inputs_hash)


def test_single_asset_is_executed_by_a_batch(tmp_path):
    import mobility

    asset = _CountingFileAsset(name="single", cache_folder=tmp_path)
    assert not hasattr(asset, "get")
    assert mobility.batch(value=mobility.outputs.asset(asset)).compute() == {"value": "created-single"}


def test_stale_chain_is_rebuilt_without_repeated_descendant_searches(tmp_path, monkeypatch):
    import networkx as nx
    import mobility.runtime.assets.resolver as resolver_module

    _reset_counts()
    node = None
    for index in range(100):
        node = _CountingFileAsset(name=f"asset-{index}", cache_folder=tmp_path, child=node)
    monkeypatch.setattr(nx, "descendants", lambda *args: pytest.fail("repeated descendant search"))
    monkeypatch.setattr(resolver_module, "record_file_asset_use", lambda asset: None)
    with asset_resolution_context():
        assert node._get() == "created-asset-99"
    assert len(_CountingFileAsset.create_calls) == 100
    assert all(count == 1 for count in _CountingFileAsset.status_checks.values())


def test_persistent_domain_assets_declare_their_policy():
    from mobility.spatial.transport_zones import TransportZones
    from mobility.surveys.survey_plan_steps import MobilitySurveyPlanSteps
    from mobility.surveys.survey_plans import MobilitySurveyPlans
    from mobility.transport.costs.path.path_travel_costs import PathTravelCostsTable
    from mobility.trips.group_day_trips.evaluation.population_weighted_plan_steps import PopulationWeightedPlanSteps

    for asset_class in (TransportZones, MobilitySurveyPlanSteps, MobilitySurveyPlans, PopulationWeightedPlanSteps):
        assert asset_class.__dict__["cache_policy"] is CachePolicy.PERSISTENT
    assert PathTravelCostsTable.__dict__["cache_policy"] is CachePolicy.REUSE_FILE_WRITE_TEMPORARY


@pytest.mark.parametrize("order", ["child_only", "child_first", "parent_first"])
def test_rebuilt_dependency_invalidates_later_requested_child(tmp_path, order):
    import mobility

    class Parent(FileAsset):
        def __init__(self):
            super().__init__({"name": "parent"}, tmp_path / "parent.txt")

        def get_cached_asset(self):
            return self.cache_path.read_text(encoding="utf-8")

        def create_and_get_asset(self):
            self.cache_path.write_text("new", encoding="utf-8")
            return "new"

    class Child(FileAsset):
        def __init__(self, parent):
            super().__init__({"parent": parent}, tmp_path / "child.txt")

        def get_cached_asset(self):
            return self.cache_path.read_text(encoding="utf-8")

        def create_and_get_asset(self):
            value = self.inputs["parent"]._get()
            self.cache_path.write_text(value, encoding="utf-8")
            return value

    parent = Parent()
    child = Child(parent)
    parent.cache_path.write_text("old", encoding="utf-8")
    parent.hash_path.write_text("stale", encoding="utf-8")
    child.cache_path.write_text("old", encoding="utf-8")
    child.update_hash(child.inputs_hash)
    outputs = {"parent": mobility.outputs.asset(parent), "child": mobility.outputs.asset(child)}
    if order == "child_only":
        outputs.pop("parent")
    elif order == "child_first":
        outputs = dict(reversed(list(outputs.items())))
    expected = {name: "new" for name in outputs}
    assert mobility.batch(**outputs).compute() == expected


def test_private_asset_resolution_requires_execution_context(tmp_path):
    from mobility.runtime.assets.planning import PreviewRequiresExecution, asset_planning_context

    asset = _CountingFileAsset(name="private", cache_folder=tmp_path)
    with pytest.raises(RuntimeError, match="only be resolved during batch execution"):
        asset._get()
    with asset_planning_context(), pytest.raises(PreviewRequiresExecution):
        asset._get()
    with asset_resolution_context():
        assert asset._get() == "created-private"


def test_batch_explains_persistent_asset_reuse(tmp_path):
    import mobility

    _reset_counts()
    asset = _CountingFileAsset(name="planned", cache_folder=tmp_path)
    batch = mobility.batch(value=mobility.outputs.asset(asset))
    before = next(item for item in batch.explain()["cache_actions"]
                  if item["asset"] == "_CountingFileAsset")
    assert before["policy"] == "persistent"
    assert before["action"] == "build and save persistent artifact"
    assert not _CountingFileAsset.create_calls
    assert batch.compute()["value"] == "created-planned"
    after = next(item for item in batch.explain()["cache_actions"]
                 if item["asset"] == "_CountingFileAsset")
    assert after["action"] == "read persistent artifact"
    assert batch.compute()["value"] == "created-planned"
    assert _CountingFileAsset.create_calls == ["planned"]


def test_unreturned_persistent_dependency_is_reused_and_naming_it_keeps_identity(tmp_path):
    import mobility

    _reset_counts()
    child = _CountingFileAsset(name="dependency", cache_folder=tmp_path)

    class Consumer(InMemoryAsset):
        def create_and_get_asset(self):
            return self.inputs["source"]._get().upper()

    first = Consumer({"source": child})
    assert mobility.batch(value=mobility.outputs.asset(first)).compute()["value"] == "CREATED-DEPENDENCY"
    equivalent = _CountingFileAsset(name="dependency", cache_folder=tmp_path)
    second = Consumer({"source": equivalent})
    assert mobility.batch(value=mobility.outputs.asset(second)).compute()["value"] == "CREATED-DEPENDENCY"
    named = mobility.batch(value=mobility.outputs.asset(second),
                           dependency=mobility.outputs.asset(equivalent)).compute()
    assert named == {"value": "CREATED-DEPENDENCY", "dependency": "created-dependency"}
    assert equivalent.inputs_hash == child.inputs_hash
    assert equivalent.cache_path == child.cache_path
    assert equivalent.cache_policy is child.cache_policy is CachePolicy.PERSISTENT
    assert _CountingFileAsset.create_calls == ["dependency"]


def test_prepared_source_cache_tracks_bytes_parser_and_options(tmp_path):
    import hashlib
    import mobility

    source = tmp_path / "source.csv"
    source.write_text("value\n1\n", encoding="utf-8")
    builds = []

    class PreparedRows(FileAsset):
        def __init__(self, *, parser_version, multiplier):
            super().__init__({
                "source_digest": hashlib.sha256(source.read_bytes()).hexdigest(),
                "parser_version": parser_version,
                "multiplier": multiplier,
            }, tmp_path / "prepared.parquet")

        def get_cached_asset(self):
            return pl.read_parquet(self.cache_path)

        def create_and_get_asset(self):
            builds.append(self.inputs_hash)
            result = pl.read_csv(source).with_columns(pl.col("value") * self.inputs["multiplier"])
            result.write_parquet(self.cache_path)
            return result

    def run(version=1, multiplier=1):
        asset = PreparedRows(parser_version=version, multiplier=multiplier)
        return mobility.batch(rows=mobility.outputs.asset(asset)).compute()["rows"]["value"].to_list()

    assert run() == [1]
    assert run() == [1]
    assert len(builds) == 1
    source.write_text("value\n2\n", encoding="utf-8")
    assert run() == [2]
    assert run(version=2) == [2]
    assert run(version=2, multiplier=2) == [4]
    assert len(builds) == 4


def test_failed_persistent_rebuild_cannot_leave_valid_marker(tmp_path, monkeypatch):
    asset = _CountingFileAsset(name="interrupted", cache_folder=tmp_path)
    _mark_cached(asset)

    def fail():
        asset.cache_path.write_text("partial", encoding="utf-8")
        raise OSError("build failed")

    monkeypatch.setattr(asset, "create_and_get_asset", fail)
    with asset_resolution_context() as resolver, pytest.raises(OSError, match="build failed"):
        resolver._rebuild_asset(asset)
    assert not asset.hash_path.exists()
    assert asset.is_update_needed()


def test_reuse_file_or_write_temporary_policy(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))

    class TemporaryCost(_CountingFileAsset):
        cache_policy = CachePolicy.REUSE_FILE_WRITE_TEMPORARY

        def create_and_get_asset(self):
            self.cache_path.write_text("temporary cost", encoding="utf-8")
            return self.cache_path.read_text(encoding="utf-8")

    asset = TemporaryCost(name="cost", cache_folder=tmp_path)
    with asset_resolution_context() as resolver:
        assert asset._get() == "temporary cost"
        temporary = resolver.execution_cost_output_paths[asset_graph_key(asset)]
        assert temporary.exists()
        assert not asset.cache_path.exists()
        assert not asset.hash_path.exists()
    assert not temporary.exists()

    asset.cache_path.write_text("persistent cost", encoding="utf-8")
    asset.update_hash(asset.inputs_hash)
    with asset_resolution_context():
        assert asset._get() == "persistent cost"
    assert asset.cache_path.read_text(encoding="utf-8") == "persistent cost"


def test_transient_file_does_not_read_or_replace_persistent_cache(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))

    class TemporaryFile(_CountingFileAsset):
        cache_policy = CachePolicy.TRANSIENT

    asset = TemporaryFile(name="transient", cache_folder=tmp_path)
    asset.cache_path.write_text("old file", encoding="utf-8")
    asset.update_hash(asset.inputs_hash)
    with asset_resolution_context() as resolver:
        assert asset._get() == "created-transient"
        scratch = resolver.execution_cost_output_paths[asset_graph_key(asset)]
        assert scratch.read_text(encoding="utf-8") == "created-transient"
        assert asset._get() == "created-transient"
        resolver.release_in_memory_asset(asset)
        assert asset._get() == "created-transient"
    assert not scratch.exists()
    assert asset.cache_path.read_text(encoding="utf-8") == "old file"
    assert asset.get_cached_hash() == asset.inputs_hash


def test_returned_temporary_file_and_lazy_table_outlive_batch(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))

    class TemporaryParquet(FileAsset):
        cache_policy = CachePolicy.TRANSIENT

        def __init__(self, *, lazy):
            self.lazy = lazy
            super().__init__({"lazy": lazy}, tmp_path / "rows.parquet")

        def create_and_get_asset(self):
            pl.DataFrame({"value": [1, 2]}).write_parquet(self.cache_path)
            return self.get_cached_asset()

        def get_cached_asset(self):
            return pl.scan_parquet(self.cache_path) if self.lazy else self.cache_path

    path_asset = TemporaryParquet(lazy=False)
    lazy_asset = TemporaryParquet(lazy=True)
    result = mobility.batch(path=mobility.outputs.asset(path_asset),
                            rows=mobility.outputs.asset(lazy_asset)).compute()
    path, rows = result["path"], result["rows"]
    assert pl.read_parquet(path)["value"].to_list() == [1, 2]
    assert rows.collect()["value"].to_list() == [1, 2]
    assert not path_asset.cache_path.exists()
    assert not lazy_asset.cache_path.exists()
    derived_path = path.with_suffix(".parquet")
    assert derived_path.read_bytes() == path.read_bytes()
    path.close()
    rows.close()
    assert not path.exists()


def test_returned_files_share_ownership_without_copying(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    monkeypatch.setenv("MOBILITY_TEMPORARY_DISK_LIMIT_BYTES", "3072")

    class TwoFiles(FileAsset):
        cache_policy = CachePolicy.TRANSIENT

        def __init__(self):
            super().__init__({}, {"first": tmp_path / "first", "second": tmp_path / "second"})

        def create_and_get_asset(self):
            for path in self.cache_path.values():
                path.write_bytes(b"x" * 1024)
            return self.cache_path

        def get_cached_asset(self):
            return self.cache_path

    files = mobility.batch(files=mobility.outputs.asset(TwoFiles())).compute()["files"]
    assert files["first"].read_bytes() == files["second"].read_bytes() == b"x" * 1024
    assert files["first"]._directory_owner is files["second"]._directory_owner
    files["first"].close()
    assert not files["second"].exists()


def test_returned_spill_files_are_copied_once_and_share_ownership(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    asset = InMemoryAsset({"name": "spill"})
    with asset_resolution_context() as resolver:
        source = resolver.temporary_asset_path(asset, suffix=".txt")
        source.write_text("value", encoding="utf-8")
        first, second = resolver.own_returned_files([source, source])
        assert first == second
        assert first._directory_owner is second._directory_owner
    assert first.read_text(encoding="utf-8") == "value"
    first.close()
    assert not second.exists()


def test_failed_temporary_file_build_cleans_scratch(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))

    class FailedFile(_CountingFileAsset):
        cache_policy = CachePolicy.TRANSIENT

        def create_and_get_asset(self):
            self.cache_path.write_text("partial", encoding="utf-8")
            raise RuntimeError("failed build")

    asset = FailedFile(name="failed", cache_folder=tmp_path)
    with asset_resolution_context(), pytest.raises(RuntimeError, match="failed build"):
        asset._get()
    assert not asset.cache_path.exists()
    assert not list((tmp_path / "temporary").glob("mobility-run-assets-*"))


def test_failed_batch_cleans_a_temporary_result_already_prepared(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))

    class TemporaryPath(_CountingFileAsset):
        cache_policy = CachePolicy.TRANSIENT

        def create_and_get_asset(self):
            self.cache_path.write_text("result", encoding="utf-8")
            return self.cache_path

    class Fail(InMemoryAsset):
        def create_and_get_asset(self):
            raise RuntimeError("later output failed")

    request = mobility.batch(
        first=mobility.outputs.asset(TemporaryPath(name="path", cache_folder=tmp_path)),
        second=mobility.outputs.asset(Fail({})),
    )
    with pytest.raises(RuntimeError, match="later output failed"):
        request.compute()
    assert not list((tmp_path / "temporary").glob("result-*"))
    assert not list((tmp_path / "temporary").glob("mobility-run-assets-*"))


def test_missing_scratch_dependency_does_not_invalidate_persistent_output(tmp_path, monkeypatch):
    import mobility

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    builds = []

    class Scratch(_CountingFileAsset):
        cache_policy = CachePolicy.TRANSIENT

        def create_and_get_asset(self):
            builds.append("scratch")
            return super().create_and_get_asset()

    class Persistent(_NestedReadAsset):
        def create_and_get_asset(self):
            builds.append("persistent")
            return super().create_and_get_asset()

    scratch = Scratch(name="scratch", cache_folder=tmp_path)
    result = Persistent(name="result", child=scratch, cache_folder=tmp_path)
    request = mobility.batch(value=mobility.outputs.asset(result))
    assert request.compute()["value"] == "created-result"
    assert request.compute()["value"] == "created-result"
    assert builds == ["persistent", "scratch"]


def test_unreturned_temporary_dependency_is_released_after_last_task(tmp_path, monkeypatch):
    import mobility
    from mobility.outputs import AssetOutput
    from mobility.runtime.assets.resolver import get_current_asset_resolver

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    builds = []
    scratch = []

    class TemporaryFile(_CountingFileAsset):
        cache_policy = CachePolicy.TRANSIENT

        def create_and_get_asset(self):
            builds.append(self.cache_path)
            self.cache_path.write_text("shared", encoding="utf-8")
            scratch.append(self.cache_path)
            return "shared"

    class Consumer(InMemoryAsset):
        def create_and_get_asset(self):
            value = self.inputs["source"]._get()
            assert scratch[0].exists()
            return value

    class CheckRelease(InMemoryAsset):
        def create_and_get_asset(self):
            resolver = get_current_asset_resolver()
            assert asset_graph_key(source) not in resolver.in_memory_values
            assert not scratch[0].exists()
            return "released"

    source = TemporaryFile(name="shared", cache_folder=tmp_path)
    first = Consumer({"source": source, "id": 1})
    second = Consumer({"source": source, "id": 2})
    check = CheckRelease({})
    # Separate groups represent separate tasks while sharing the dependency.
    def output(asset):
        return AssetOutput("asset", model=object(), options={"asset": asset})

    values = mobility.batch(first=output(first), second=output(second), check=output(check)).compute()
    assert values == {"first": "shared", "second": "shared", "check": "released"}
    assert len(builds) == 1


def test_pinned_state_survives_release_and_unpins_after_failure():
    """A step consumer must not evict a shared state, even if it spilled."""
    asset = InMemoryAsset({"name": "pinned-state"})
    with asset_resolution_context() as resolver:
        value = resolver.get_in_memory_asset(asset, object)
        key = asset_graph_key(asset)
        resolver.shared_asset_keys.add(key)
        resolver.spilled_asset_keys.add(key)
        with pytest.raises(RuntimeError, match="consumer failed"):
            with resolver.pin_in_memory_assets([asset]):
                with resolver.pin_in_memory_assets([asset]):
                    resolver.release_in_memory_asset(asset)
                    assert resolver.in_memory_values[key] is value
                resolver.release_in_memory_asset(asset)
                assert resolver.in_memory_values[key] is value
                raise RuntimeError("consumer failed")
        resolver.release_in_memory_asset(asset)
        assert key not in resolver.in_memory_values


def test_shared_asset_spill_obeys_temporary_disk_limit(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    monkeypatch.setenv("MOBILITY_TEMPORARY_DISK_LIMIT_BYTES", "1")
    asset = InMemoryAsset({"name": "limited-shared-table"})
    with pytest.raises(TemporaryDiskLimitExceeded, match="temporary files reached"):
        with asset_resolution_context() as resolver:
            resolver.shared_asset_keys.add(asset_graph_key(asset))
            resolver.get_in_memory_asset(asset, lambda: pl.DataFrame({"value": [1]}))
    assert managed_temporary_disk_usage() == 0


def test_releasing_execution_cost_preserves_existing_cache(tmp_path):
    """One execution must not delete a cost file shared with another run."""
    class SharedCost(_CountingFileAsset):
        cache_policy = CachePolicy.REUSE_FILE_WRITE_TEMPORARY

    asset = SharedCost(name="cost", cache_folder=tmp_path)
    _mark_cached(asset)
    original = asset.cache_path.read_bytes()
    marker = asset.hash_path.read_bytes()
    with asset_resolution_context() as resolver:
        assert resolve_for_test(asset) == "created-cost"
        resolver._discard_execution_cost_asset(asset_graph_key(asset))
    assert asset.cache_path.read_bytes() == original
    assert asset.hash_path.read_bytes() == marker
    assert resolve_for_test(asset) == "created-cost"


def test_resolver_rebuilds_downstream_assets_when_upstream_is_stale(tmp_path):
    """A stale upstream file asset invalidates all downstream file assets."""
    _reset_counts()
    child = _CountingFileAsset(name="child", cache_folder=tmp_path / "child")
    bridge = _CountingFileAsset(
        name="bridge",
        cache_folder=tmp_path / "bridge",
        child=child,
    )
    root = _CountingFileAsset(name="root", cache_folder=tmp_path / "root", child=bridge)
    for asset in [child, bridge, root]:
        _mark_cached(asset)
    child.hash_path.write_text("old-child-inputs", encoding="utf-8")
    _reset_counts()

    value = resolve_for_test(root)

    assert value == "created-root"
    assert _CountingFileAsset.create_calls == ["child", "bridge", "root"]


def test_resolver_reuses_ready_assets_for_nested_get_calls(tmp_path):
    """Nested reads use the active resolver instead of rechecking the same child."""
    _reset_counts()
    child = _CountingFileAsset(name="child", cache_folder=tmp_path / "child")
    root = _NestedReadAsset(name="root", cache_folder=tmp_path / "root", child=child)

    resolve_for_test(root)

    assert _CountingFileAsset.create_calls == ["child", "root"]
    assert _CountingFileAsset.status_checks["child"] == 1


def test_resolver_context_shares_ready_assets_across_root_reads(tmp_path):
    """One explicit resolver context can cover several root asset reads."""
    _reset_counts()
    first_child = _CountingFileAsset(name="shared", cache_folder=tmp_path / "child")
    second_child = _CountingFileAsset(name="shared", cache_folder=tmp_path / "child")
    first_root = _CountingFileAsset(
        name="first-root",
        cache_folder=tmp_path / "first-root",
        child=first_child,
    )
    second_root = _CountingFileAsset(
        name="second-root",
        cache_folder=tmp_path / "second-root",
        child=second_child,
    )

    with asset_resolution_context():
        resolve_for_test(first_root)
        resolve_for_test(second_root)

    assert _CountingFileAsset.create_calls == ["shared", "first-root", "second-root"]
    assert _CountingFileAsset.status_checks["shared"] == 1


def test_resolver_does_not_recheck_ready_root_asset(tmp_path):
    """Repeated reads of the same root asset are cheap inside one context."""
    _reset_counts()
    asset = _CountingFileAsset(name="root", cache_folder=tmp_path)

    with asset_resolution_context():
        assert resolve_for_test(asset) == "created-root"
        assert resolve_for_test(asset) == "created-root"

    assert _CountingFileAsset.create_calls == ["root"]
    assert _CountingFileAsset.status_checks["root"] == 1


def test_update_ancestors_keeps_existing_upstream_only_contract(tmp_path):
    """The compatibility method still rebuilds ancestors, not the root asset."""
    _reset_counts()
    child = _CountingFileAsset(name="child", cache_folder=tmp_path / "child")
    root = _CountingFileAsset(name="root", cache_folder=tmp_path / "root", child=child)

    root.update_ancestors_if_needed()

    assert _CountingFileAsset.create_calls == ["child"]


def test_resolver_passes_get_arguments_to_requested_root_asset(tmp_path):
    """Root get arguments are preserved for assets that use them while creating."""
    asset = _ArgumentAsset(cache_folder=tmp_path)

    with asset_resolution_context():
        assert resolve_for_test(asset, token="bbox") == "created-bbox"
        assert resolve_for_test(asset, token="other") == "cached-other-bbox"


def test_temporary_assets_use_project_folder_and_are_removed(tmp_path, monkeypatch):
    """Temporary assets stay in the selected project and disappear after use."""
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    asset = _CountingFileAsset(name="example", cache_folder=tmp_path)
    with asset_resolution_context() as resolver:
        spill = resolver._spill_path(asset, suffix=".parquet")
        external = resolver.temporary_asset_path(asset, suffix=".txt")
        assert spill.parent.parent == tmp_path / "temporary"
        assert external.parent == spill.parent
        spill.write_text("temporary", encoding="utf-8")
    assert not spill.exists()


def test_temporary_folder_defaults_to_package_data(tmp_path, monkeypatch):
    from mobility.runtime.temporary import temporary_folder

    monkeypatch.delenv("MOBILITY_PROJECT_DATA_FOLDER", raising=False)
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    assert temporary_folder() == tmp_path / "projects" / "temporary"
