"""Save numeric benchmark outputs."""

from collections.abc import Mapping
from pathlib import Path

import pandas as pd
import polars as pl


def _table_path(directory: Path, name: str) -> Path:
    if not all(
        part and all(character.isascii() and (character.isalnum() or character in "_-") for character in part)
        for part in name.split(".")
    ):
        raise ValueError(f"Invalid benchmark table name {name!r}. Use letters, digits, underscores, hyphens or dots.")
    return directory / "tables" / f"{name}.parquet"


def write_tables(output_dir: Path, results: Mapping) -> dict:
    """Save output tables and any source metadata returned alongside them."""
    written = set()
    metadata = {}
    for name, result in _named_tables(results):
        path = _table_path(output_dir, name)
        if path in written:
            raise ValueError(f"The benchmark returned more than one table named {name!r}.")
        if isinstance(result, pl.LazyFrame):
            result = result.collect()
        if isinstance(result, pd.DataFrame):
            result = pl.from_pandas(result)
        if result is None or isinstance(result, (str, int, float, bool)):
            metadata[name] = result
            continue
        if not isinstance(result, pl.DataFrame):
            raise TypeError(f"Benchmark output {name!r} must be a table or scalar source metadata.")
        path.parent.mkdir(parents=True, exist_ok=True)
        result.write_parquet(path)
        written.add(path)
    return metadata


def _named_tables(results, prefix=""):
    for name, result in results.items():
        name = f"{prefix}{name}"
        if isinstance(result, Mapping):
            yield from _named_tables(result, prefix=f"{name}.")
        else:
            yield name, result
