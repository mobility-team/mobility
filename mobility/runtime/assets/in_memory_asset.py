from typing import Any

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.cache_policy import CachePolicy
from mobility.runtime.assets.planning import PreviewRequiresExecution, is_planning
from mobility.runtime.assets.resolver import (
    asset_resolution_context,
    get_current_asset_resolver,
)

class InMemoryAsset(Asset):
    """Asset whose value exists only for the active resolution context."""

    cache_policy = CachePolicy.TRANSIENT

    def __init__(self, inputs):
        super().__init__(inputs)

    def get_cached_hash(self):
        return self.inputs_hash


    def _resolve(self, resolver, *args: Any, **kwargs: Any):
        return self._resolve_value(resolver, *args, **kwargs)

    def _resolve_value(self, resolver, *args: Any, **kwargs: Any):
        return resolver.get_in_memory_asset(
            self,
            lambda: self.create_and_get_asset(*args, **kwargs),
            spill_to_disk=getattr(self, "spill_execution_value", None),
            load_from_disk=getattr(self, "load_execution_value", None),
        )

    def create_and_get_asset(self):
        raise NotImplementedError(
            f"{self.__class__.__name__} must implement create_and_get_asset()."
        )
