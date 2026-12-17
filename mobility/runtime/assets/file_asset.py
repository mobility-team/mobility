import pathlib

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.cache_policy import CachePolicy
from mobility.runtime.assets.graph import effective_inputs_hash
from mobility.runtime.assets.context import asset_binding_context, current_bindings
from mobility.runtime.assets.planning import PreviewRequiresExecution, is_planning
from mobility.runtime.assets.resolver import (
    asset_resolution_context,
    get_current_asset_resolver,
)
from mobility.runtime.project_cache import forget_file_asset_use
from typing import Any
from abc import abstractmethod


class FileAsset(Asset):
    """
    Abstract base class representing an Asset, with functionality for cache validation
    based on input hash comparison.

    Attributes:
        inputs (Dict): A dictionary of inputs used to generate the Asset.
        cache_path (pathlib.Path): The file path for storing the Asset.
        hash_path (pathlib.Path): The file path for storing the hash of the inputs.
        inputs_hash (str): The hash of the inputs.

    Methods:
        get_cached_asset: Abstract method to retrieve a cached Asset.
        create_and_get_asset: Abstract method to create and retrieve an Asset.
        _get: Resolves the Asset inside an active batch.
        compute_inputs_hash: Computes a hash based on the inputs.
        is_update_needed: Checks if an update is needed based on the input hash.
        get_cached_hash: Retrieves the cached hash from the file system.
        update_hash: Updates the cached hash with a new hash value.
    """
    
    cache_policy = CachePolicy.PERSISTENT

    def __init__(self, inputs: dict, cache_path: pathlib.Path | dict[str, pathlib.Path]):
        """
        Initializes the Asset instance with given inputs and cache path.

        Args:
            inputs (Dict): The inputs used for creating or updating the Asset.
            cache_path (pathlib.Path): The path where the Asset is cached.
        """
        
        super().__init__(inputs)
        
        if isinstance(cache_path, dict):
            
            self.cache_path = {k: cp.parent / (self.inputs_hash + "-" + cp.name) for k, cp in cache_path.items()}
            self.hash_path = self._cache_path[list(self._cache_path.keys())[0]].with_suffix(".inputs-hash")
            for path in self._cache_path.values():
                if not is_planning():
                    path.parent.mkdir(parents=True, exist_ok=True)
            
        else:
            
            cache_path = pathlib.Path(cache_path)
            basename = cache_path.name
            filename = self.inputs_hash + "-" + basename
            cache_path = cache_path.parent / filename
            self.cache_path = cache_path.parent / filename
            self.hash_path = cache_path.with_suffix(".inputs-hash")
            # Asset builders can write directly to their cache path.
            if not is_planning():
                cache_path.parent.mkdir(parents=True, exist_ok=True)
            
    
    @abstractmethod
    def get_cached_asset(self):
        pass

    def _execution_path(self, path):
        """Keep different dependency versions in different cache files."""
        if current_bindings.get() is None:
            return path
        version = effective_inputs_hash(self)
        if version == self.inputs_hash:
            return path
        prefix = self.inputs_hash + "-"

        def select(item):
            if item.name.startswith(version + "-"):
                return item
            name = item.name[len(prefix):] if item.name.startswith(prefix) else item.name
            return item.with_name(version + "-" + name)

        if isinstance(path, dict):
            return {key: select(value) for key, value in path.items()}
        return select(path)

    @property
    def cache_path(self):
        return self._execution_path(self._cache_path)

    @cache_path.setter
    def cache_path(self, value):
        self._cache_path = value

    @property
    def hash_path(self):
        return self._execution_path(self._hash_path)

    @hash_path.setter
    def hash_path(self, value):
        self._hash_path = value

    @abstractmethod
    def create_and_get_asset(self):
        pass
    
        

    def _resolve(self, resolver, *args, **kwargs):
        if self.cache_policy is not CachePolicy.PERSISTENT:
            return resolver.get_temporary_file_asset(self, *args, **kwargs)
        return resolver.get(self, *args, **kwargs)

    def is_update_needed(self) -> bool:
        """
        Determine whether the asset requires an update.
    
        An update is needed if the recorded input hash differs from the current one
        or if the cached output file(s) are missing.
    
        Returns:
            bool: True if the asset is outdated or missing, False otherwise.
        """
        with asset_binding_context():
            return self.inputs_changed() or self.assets_missing()
    
    def inputs_changed(self):
        """
        Check whether the asset's input hash differs from the cached version.
        
        Returns:
            bool: True if the cached hash does not match the current input hash.
        """
        return self.get_cached_hash() != effective_inputs_hash(self)
        
    def assets_missing(self):
        """
        Check whether the cached output file(s) exist.
        
        Returns:
            bool: True if any expected cache file is missing, False otherwise.
        """
        with asset_binding_context():
            if isinstance(self.cache_path, dict):
                file_exists = all(cp.exists() for cp in self.cache_path.values())
            else:
                file_exists = self.cache_path.exists()
            return not file_exists
            
    def update_ancestors_if_needed(self):
        """
        Identify and rebuild stale ancestor FileAssets in dependency order.
        
        Builds a directed acyclic graph (DAG) of upstream FileAssets and determines
        which ones require updates. Those assets, along with all their descendants,
        are rebuilt in topological order. Each rebuilt asset also has its input hash
        refreshed after creation.
        
        Raises:
            RuntimeError: If a dependency cycle is detected among FileAssets.
        """
        
        resolver = get_current_asset_resolver()
        if resolver is not None:
            resolver.prepare_upstream_assets(self)
            return None

        with asset_resolution_context() as resolver:
            resolver.prepare_upstream_assets(self)
        return None
        
    def get_cached_hash(self) -> str:
        """
        Retrieves the cached hash of the Asset's inputs from the file system.

        Returns:
            The cached hash string if it exists, otherwise None.
        """
        with asset_binding_context():
            if self.hash_path.exists():
                with open(self.hash_path, "r") as f:
                    return f.read()
        return None
    
    def update_hash(self, new_hash: str) -> None:
        """
        Updates the cached hash of the Asset's inputs with a new hash.

        Args:
            new_hash (str): The new hash string to be cached.
        """
        self.inputs_hash = new_hash
        self.hash_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.hash_path, "w") as f:
            f.write(effective_inputs_hash(self))
            

    def remove(self):
        with asset_binding_context():
            for path in self._cache_paths_to_remove():
                path = pathlib.Path(path)
                if path.exists():
                    path.unlink()
            forget_file_asset_use(self)

    def _cache_paths_to_remove(self):
        if isinstance(self.cache_path, dict):
            paths = [pathlib.Path(path) for path in self.cache_path.values()]
        else:
            paths = [pathlib.Path(self.cache_path)]

        # Some focused cleanup callers only provide output paths. Normal
        # FileAsset instances always have a hash marker, which is removed too.
        hash_path = getattr(self, "hash_path", None)
        if hash_path is not None:
            paths.append(pathlib.Path(hash_path))
        return paths
            
