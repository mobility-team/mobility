import pathlib
import weakref
from typing import Any

import networkx as nx

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.cache_policy import CachePolicy
from mobility.runtime.assets.context import current_bindings
from mobility.runtime.assets.input_hashing import hash_inputs


def build_asset_graph(
    root_asset: Asset,
    *,
    include_root: bool = True,
    file_assets_only: bool = False,
    include_node_data: bool = True,
) -> nx.DiGraph:
    """Build the dependency graph under one asset.

    Args:
        root_asset: Asset used as the graph root.
        include_root: If ``True``, include ``root_asset`` as a graph node.
            If ``False``, only include assets found in its inputs.
        file_assets_only: If ``True``, only keep file-backed assets. This is
            the execution graph used by ``FileAsset`` before it rebuilds stale
            dependencies.
        include_node_data: If ``True``, attach cache status and display
            metadata to graph nodes. Runtime rebuild logic keeps this disabled
            so it does not do viewer-only filesystem checks.

    Returns:
        A directed graph where edges point from an input asset to the asset that
        depends on it.
    """

    graph = nx.DiGraph()
    canonical_assets = {}
    visited_asset_keys = set()

    def canonical_asset(asset: Asset) -> Asset:
        key = asset_graph_key(asset)
        if key not in canonical_assets:
            canonical_assets[key] = asset
        return canonical_assets[key]

    def add_asset(asset: Asset) -> Asset:
        asset = canonical_asset(asset)
        asset_key = asset_graph_key(asset)
        if include_node_data:
            graph.add_node(asset, **asset_graph_node_data(asset))
        else:
            graph.add_node(asset)

        if asset_key in visited_asset_keys:
            return asset

        visited_asset_keys.add(asset_key)
        for input_name, input_value in asset.inputs.items():
            for dependency in iter_asset_dependencies(
                input_value,
                file_assets_only=file_assets_only,
            ):
                dependency = add_asset(dependency)
                graph.add_edge(dependency, asset, input_name=input_name)

        return asset

    if include_root and (not file_assets_only or is_file_asset(root_asset)):
        add_asset(root_asset)
    else:
        for input_value in root_asset.inputs.values():
            for dependency in iter_asset_dependencies(
                input_value,
                file_assets_only=file_assets_only,
            ):
                add_asset(dependency)

    return graph


def build_asset_graph_from_roots(
    root_assets: list[Asset] | tuple[Asset, ...],
    *,
    include_node_data: bool = True,
) -> nx.DiGraph:
    """Build one dependency graph from several root assets."""

    graph = nx.DiGraph()
    canonical_assets = {}

    def canonical_asset(asset: Asset) -> Asset:
        key = asset_graph_key(asset)
        if key not in canonical_assets:
            canonical_assets[key] = asset
        return canonical_assets[key]

    if not include_node_data:
        # Execution planning needs one shared walk, not one full traversal per
        # root. The viewer path below still records each root's run context.
        visited = set()

        def add_asset(asset):
            asset = canonical_asset(asset)
            key = asset_graph_key(asset)
            graph.add_node(asset)
            if key in visited:
                return asset
            visited.add(key)
            for input_name, value in asset.inputs.items():
                for dependency in iter_asset_dependencies(value):
                    dependency = add_asset(dependency)
                    graph.add_edge(dependency, asset, input_name=input_name)
            return asset

        for root_asset in root_assets:
            add_asset(root_asset)
        return graph

    for root_asset in root_assets:
        root_context = asset_run_context(root_asset)
        root_graph = build_asset_graph(
            root_asset,
            include_root=True,
            file_assets_only=False,
            include_node_data=include_node_data,
        )
        if include_node_data:
            for _, data in root_graph.nodes(data=True):
                data["run_contexts"] = (root_context,)

        for asset, data in root_graph.nodes(data=True):
            asset = canonical_asset(asset)
            if asset in graph:
                if include_node_data:
                    contexts = set(graph.nodes[asset].get("run_contexts", ()))
                    contexts.update(data.get("run_contexts", ()))
                    graph.nodes[asset]["run_contexts"] = tuple(sorted(contexts))
            else:
                graph.add_node(asset, **data)

        for source, target, data in root_graph.edges(data=True):
            graph.add_edge(
                canonical_asset(source),
                canonical_asset(target),
                **data,
            )
    return graph


def build_upstream_file_asset_graph(root_asset: Asset) -> nx.DiGraph:
    """Build the file-backed upstream graph used before an asset is rebuilt."""

    return build_asset_graph(
        root_asset,
        include_root=False,
        file_assets_only=True,
        include_node_data=False,
    )


def live_dependencies(roots):
    """Find graph nodes that validate live inputs before reuse."""
    bindings = current_bindings.get()
    cache = bindings if bindings is not None else {}
    visiting = set()

    def collect(node):
        key = ("live_dependencies", id(node), node.inputs_hash)
        saved = cache.get(key)
        if saved is not None and saved[0]() is node:
            return saved[1]
        if key in visiting:
            raise RuntimeError("Dependency cycle detected among assets")
        visiting.add(key)
        found = {}
        if callable(getattr(node, "validate_for_reuse", None)):
            found[asset_graph_key(node)] = node
        for value in node.inputs.values():
            for dependency in iter_asset_dependencies(value):
                for item in collect(dependency):
                    found[asset_graph_key(item)] = item
        visiting.remove(key)
        result = tuple(found.values())
        cache[key] = (weakref.ref(node), result)
        return result

    found = {}
    for root in roots:
        for item in collect(root):
            found[asset_graph_key(item)] = item
    return tuple(found.values())


def effective_inputs_hash(root):
    """Calculate dependency versions once per asset in an execution graph."""
    bindings = current_bindings.get()
    cache = bindings if bindings is not None else {}
    visiting = set()

    def collect(node):
        key = ("effective_inputs_hash", id(node), node.inputs_hash)
        saved = cache.get(key)
        if saved is not None and saved[0]() is node:
            return saved[1]
        if key in visiting:
            raise RuntimeError("Dependency cycle detected among assets")
        visiting.add(key)
        changed = False
        for value in node.inputs.values():
            for dependency in iter_asset_dependencies(value):
                version = collect(dependency)
                if version != dependency.inputs_hash:
                    changed = True
        current_hash = getattr(node, "effective_inputs_hash", None)
        if callable(current_hash):
            version = current_hash()
        elif changed:
            version = hash_inputs(node.inputs, asset_version=collect)
        else:
            version = node.inputs_hash
        visiting.remove(key)
        cache[key] = (weakref.ref(node), version)
        return version

    return collect(root)


def iter_asset_dependencies(
    value: Any,
    *,
    file_assets_only: bool = False,
    visited_assets: set[int] | None = None,
):
    """Yield assets nested in one input value."""

    if visited_assets is None:
        visited_assets = set()

    if isinstance(value, Asset):
        asset_id = id(value)
        if asset_id in visited_assets:
            return
        visited_assets.add(asset_id)

        # Some nodes describe possible work without requiring every input to
        # be built. Their consumers schedule the inputs they actually use.
        if file_assets_only and getattr(value, "lazy_dependencies", False):
            return

        # Execution-scoped files are scratch handoffs, not reusable cache
        # outputs. Their absence must not invalidate a durable result. Keep
        # walking through them so changes to their durable inputs still
        # invalidate downstream assets.
        if (
            file_assets_only
            and is_file_asset(value)
            and getattr(value, "cache_policy", CachePolicy.PERSISTENT) is not CachePolicy.PERSISTENT
        ):
            for nested in value.inputs.values():
                yield from iter_asset_dependencies(
                    nested,
                    file_assets_only=file_assets_only,
                    visited_assets=visited_assets,
                )
            return

        if not file_assets_only or is_file_asset(value):
            yield value
            return

        # Runtime cache checks keep the graph limited to FileAssets, but some
        # FileAssets are stored below in-memory assets such as transport modes.
        # Look through these in-memory assets so hidden file dependencies are
        # still rebuilt before their descendants are read.
        for nested in value.inputs.values():
            yield from iter_asset_dependencies(
                nested,
                file_assets_only=file_assets_only,
                visited_assets=visited_assets,
            )
        return

    if isinstance(value, dict):
        for nested in value.values():
            yield from iter_asset_dependencies(
                nested,
                file_assets_only=file_assets_only,
                visited_assets=visited_assets,
            )
        return

    if isinstance(value, (list, tuple, set)):
        for nested in value:
            yield from iter_asset_dependencies(
                nested,
                file_assets_only=file_assets_only,
                visited_assets=visited_assets,
            )


def is_file_asset(asset: Asset) -> bool:
    """Return True for assets backed by cache files."""

    return (
        hasattr(asset, "cache_path")
        and hasattr(asset, "hash_path")
        and hasattr(asset, "is_update_needed")
    )


def asset_graph_key(asset: Asset) -> tuple:
    """Return a stable key used to deduplicate equivalent graph assets."""

    version = effective_inputs_hash(asset) if current_bindings.get() is not None else asset.inputs_hash

    if is_file_asset(asset):
        return (
            asset.__class__,
            version,
            cache_path_value(asset),
        )
    return (asset.__class__, version)


def asset_graph_node_data(asset: Asset) -> dict[str, Any]:
    """Return plain node metadata for graph views and exports."""

    existing_outputs, missing_outputs = asset_output_paths_by_existence(asset)
    data = {
        "asset_type": asset.__class__.__name__,
        "inputs_hash": getattr(asset, "inputs_hash", None),
        "status": asset_cache_status(asset),
        "cache_path": cache_path_value(asset),
        "existing_outputs": existing_outputs,
        "missing_outputs": missing_outputs,
        "cached_hash": asset_cached_hash(asset),
    }

    # These attributes are common on simulation assets and help filter long
    # group-day-trips graphs without adding model-specific code here.
    for attribute_name in ["iteration", "scenario", "replication", "is_weekday"]:
        if hasattr(asset, attribute_name):
            data[attribute_name] = getattr(asset, attribute_name)

    return data


def asset_run_context(asset: Asset) -> str:
    """Return the scenario/day-type/replication context for a root asset."""

    scenario = getattr(asset, "scenario", None) or "default"
    replication = getattr(asset, "replication", None)
    if replication is None:
        replication = "unknown"

    is_weekday = getattr(asset, "is_weekday", None)
    if is_weekday is True:
        day_type = "weekday"
    elif is_weekday is False:
        day_type = "weekend"
    else:
        day_type = "unknown"

    sensitivity = getattr(asset, "sensitivity_case_id", None)
    if sensitivity and sensitivity != "base":
        scenario = f"{scenario} [{sensitivity}]"
    return f"{scenario}|{day_type}|{replication}"


def asset_cache_status(asset: Asset) -> str:
    """Return a simple cache status for one asset."""

    if not is_file_asset(asset):
        return "not_file_asset"

    if asset.assets_missing():
        return "missing"
    if asset.inputs_changed():
        return "stale"
    return "cached"


def asset_output_paths_by_existence(asset: Asset) -> tuple[tuple[str, str], tuple[str, str]]:
    """Split cache output paths into existing and missing groups."""

    if not is_file_asset(asset):
        return (), ()

    existing_outputs = []
    missing_outputs = []

    cache_path = getattr(asset, "cache_path", None)
    if cache_path is None:
        return (), ()
    if isinstance(cache_path, dict):
        output_paths = [
            (str(key), pathlib.Path(path))
            for key, path in sorted(cache_path.items())
        ]
    else:
        output_paths = [("output", pathlib.Path(cache_path))]

    for key, path in output_paths:
        row = (key, str(path))
        if path.exists():
            existing_outputs.append(row)
        else:
            missing_outputs.append(row)

    return tuple(existing_outputs), tuple(missing_outputs)


def asset_cached_hash(asset: Asset) -> str | None:
    """Return the on-disk input hash when an asset exposes one."""

    if not is_file_asset(asset):
        return None
    return asset.get_cached_hash()


def cache_path_value(asset: Asset) -> str | tuple[tuple[str, str], ...] | None:
    """Return cache paths as simple values that can be used in JSON-like data."""

    cache_path = getattr(asset, "cache_path", None)
    if cache_path is None:
        return None

    if isinstance(cache_path, dict):
        return tuple(
            (str(key), str(pathlib.Path(path)))
            for key, path in sorted(cache_path.items())
        )
    return str(pathlib.Path(cache_path))
