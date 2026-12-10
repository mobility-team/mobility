"""Read-only planning context for asset descriptions."""

from contextlib import contextmanager
from contextvars import ContextVar


_planning_assets = ContextVar("mobility_planning_assets", default=False)


class PreviewRequiresExecution(RuntimeError):
    """An exact plan needs an asset that cannot be resolved during preview."""


def is_planning():
    """Return whether the current operation is building a read-only preview."""
    return _planning_assets.get()


@contextmanager
def asset_planning_context():
    """Construct asset descriptions without building inputs or creating files."""
    token = _planning_assets.set(True)
    try:
        yield
    finally:
        _planning_assets.reset(token)
