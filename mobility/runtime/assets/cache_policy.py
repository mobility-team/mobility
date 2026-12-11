"""Storage and reuse rules for resolved assets."""

from enum import Enum


class CachePolicy(Enum):
    """Where a new value lives and whether an existing file can be reused."""

    PERSISTENT = "persistent"
    TRANSIENT = "transient"
    REUSE_FILE_WRITE_TEMPORARY = "reuse_file_write_temporary"


def tracks_routing_cost_lifetime(asset):
    """Identify routing values whose consumers must be tracked together."""
    return getattr(asset, "tracks_routing_cost_lifetime", False)
