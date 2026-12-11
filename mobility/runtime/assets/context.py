"""Execution context shared by asset reads and the batch resolver."""

from contextvars import ContextVar
from contextlib import contextmanager


current_resolver = ContextVar("current_asset_resolver", default=None)
current_bindings = ContextVar("current_asset_bindings", default=None)


@contextmanager
def asset_binding_context():
    """Share bound asset versions during one plan or execution."""
    if current_bindings.get() is not None:
        yield
        return
    token = current_bindings.set({})
    try:
        yield
    finally:
        current_bindings.reset(token)
