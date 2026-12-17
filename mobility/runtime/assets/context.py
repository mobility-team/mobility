"""Execution context shared by asset reads and the batch resolver."""

from contextvars import ContextVar


current_resolver = ContextVar("current_asset_resolver", default=None)
