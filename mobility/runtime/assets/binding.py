"""Bind execution-specific inputs without changing a declaration."""

from copy import copy
from pathlib import Path

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.external_file import ExternalFile, bound_sources
from mobility.runtime.assets.graph import is_file_asset
from mobility.runtime.assets.input_hashing import hash_inputs


def rebind_in_memory_asset(asset, inputs, *, attributes=None):
    """Return an in-memory asset with new inputs and a matching identity."""
    identity = hash_inputs(inputs)
    if identity == asset.inputs_hash:
        return asset
    bound = copy(asset)
    bound.inputs = inputs
    bound.inputs_hash = identity
    bound.value = None
    for name, value in inputs.items():
        setattr(bound, name, value)
    for name, value in (attributes or {}).items():
        setattr(bound, name, value)
    return bound


def bind_asset_graph(root):
    """Bind source leaves and copy only ancestors whose inputs changed.

    Existing declarations and cache paths remain tied to their original
    identities. Shared dependencies are rebound once per graph.
    """
    if not isinstance(root, Asset) or not bound_sources((root,)):
        return root
    memo = {}

    def bind(value):
        if isinstance(value, ExternalFile):
            if id(value) not in memo:
                memo[id(value)] = value.bind_for_execution()
            return memo[id(value)]
        if isinstance(value, Asset):
            if id(value) in memo:
                return memo[id(value)]
            inputs = {name: bind(item) for name, item in value.inputs.items()}
            identity = hash_inputs(inputs)
            if identity == value.inputs_hash:
                memo[id(value)] = value
                return value
            result = copy(value)
            memo[id(value)] = result
            result.inputs = inputs
            result.inputs_hash = identity
            result.value = None
            for name, item in inputs.items():
                setattr(result, name, item)
            # Some assets keep a second name for an input. Preserve that
            # alias when its dependency has been rebound.
            for name, item in value.__dict__.items():
                if name not in inputs and name not in {"inputs", "inputs_hash", "value"}:
                    if id(item) in memo:
                        setattr(result, name, memo[id(item)])
            rebind_attributes = getattr(result, "_rebind_execution_attributes", None)
            if rebind_attributes is not None:
                rebind_attributes(bind)
            if is_file_asset(value):
                def renamed(path):
                    path = Path(path)
                    prefix = value.inputs_hash + "-"
                    if not path.name.startswith(prefix):
                        raise ValueError(f"Cannot rebind cache path without its input hash: {path}")
                    return path.with_name(identity + "-" + path.name[len(prefix):])

                if isinstance(value.cache_path, dict):
                    result.cache_path = {name: renamed(path) for name, path in value.cache_path.items()}
                    first_path = next(iter(result.cache_path.values()))
                else:
                    result.cache_path = renamed(value.cache_path)
                    first_path = result.cache_path
                result.hash_path = first_path.with_suffix(".inputs-hash")
            return result
        if isinstance(value, dict):
            result = {key: bind(item) for key, item in value.items()}
            memo[id(value)] = result
            return result
        if isinstance(value, list):
            result = [bind(item) for item in value]
            memo[id(value)] = result
            return result
        if isinstance(value, tuple):
            result = tuple(bind(item) for item in value)
            memo[id(value)] = result
            return result
        if isinstance(value, set):
            result = {bind(item) for item in value}
            memo[id(value)] = result
            return result
        return value

    return bind(root)
