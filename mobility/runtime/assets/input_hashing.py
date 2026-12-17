import hashlib
import json
import pathlib
from dataclasses import fields, is_dataclass
from typing import TYPE_CHECKING, Any

import geopandas as gpd
import pandas as pd
from pandas.util import hash_pandas_object
from pydantic import BaseModel

if TYPE_CHECKING:
    from .asset import Asset


def to_stable_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def to_stable_json_key(value: Any) -> str:
    return to_stable_json_bytes(value).decode("utf-8")


def normalize_asset_for_hash(value: "Asset", asset_version=None) -> dict[str, str]:
    # Dependency identity comes from its inputs; disk hashes validate cached outputs.
    return {"__asset__": asset_version(value) if asset_version else value.inputs_hash}


def normalize_sequence_for_hash(value: list[Any] | tuple[Any, ...], asset_version=None) -> dict[str, list[Any]]:
    tag = "__tuple__" if isinstance(value, tuple) else "__list__"
    return {tag: [normalize_for_hash(item, asset_version) for item in value]}


def normalize_set_for_hash(value: set[Any], asset_version=None) -> dict[str, list[Any]]:
    items = [normalize_for_hash(item, asset_version) for item in value]
    items.sort(key=to_stable_json_key)
    return {"__set__": items}


def normalize_mapping_for_hash(value: dict[Any, Any], asset_version=None) -> dict[str, list[list[Any]]]:
    items = [
        [normalize_for_hash(key, asset_version), normalize_for_hash(item, asset_version)]
        for key, item in value.items()
    ]
    items.sort(key=lambda pair: to_stable_json_key(pair[0]))
    return {"__dict__": items}


def normalize_dataclass_for_hash(value: Any, asset_version=None) -> dict[str, Any]:
    return {
        "__dataclass__": value.__class__.__qualname__,
        "fields": {
            field.name: normalize_for_hash(getattr(value, field.name), asset_version)
            for field in fields(value)
        },
    }


def normalize_path_for_hash(value: pathlib.Path) -> dict[str, str]:
    return {"__path__": str(value)}


def normalize_geodataframe_for_hash(value: gpd.GeoDataFrame) -> dict[str, str]:
    geom_hash = hashlib.sha256(b"".join(value.geometry.to_wkb())).hexdigest()
    attr_hash = hash_pandas_object(value.drop(columns="geometry"), index=True).sum()
    digest = hashlib.sha256((geom_hash + str(attr_hash)).encode("utf-8")).hexdigest()
    return {"__geodataframe__": digest}


def normalize_dataframe_for_hash(value: pd.DataFrame) -> dict[str, str]:
    digest = str(hash_pandas_object(value, index=True).sum())
    return {"__dataframe__": digest}


def normalize_pydantic_for_hash(value: BaseModel, asset_version=None) -> dict[str, Any]:
    return {
        "__pydantic__": value.__class__.__qualname__,
        # Preserve the existing JSON representation for ordinary parameters.
        # Nested assets use the same input-hash handler as direct dependencies.
        "value": normalize_for_hash(value.model_dump(
            mode="json", fallback=lambda item: normalize_for_hash(item, asset_version),
            context={"asset_hash": True},
        ), asset_version),
    }


def normalize_scalar_for_hash(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise TypeError(f"Unsupported input type for asset hashing: {type(value).__qualname__}")


def normalize_for_hash(value: Any, asset_version=None) -> Any:
    from .asset import Asset

    if isinstance(value, Asset):
        return normalize_asset_for_hash(value, asset_version)
    if isinstance(value, (list, tuple)):
        return normalize_sequence_for_hash(value, asset_version)
    if isinstance(value, set):
        return normalize_set_for_hash(value, asset_version)
    if is_dataclass(value):
        return normalize_dataclass_for_hash(value, asset_version)
    if isinstance(value, dict):
        return normalize_mapping_for_hash(value, asset_version)
    if isinstance(value, pathlib.Path):
        return normalize_path_for_hash(value)
    if isinstance(value, gpd.GeoDataFrame):
        return normalize_geodataframe_for_hash(value)
    if isinstance(value, pd.DataFrame):
        return normalize_dataframe_for_hash(value)
    if isinstance(value, BaseModel):
        return normalize_pydantic_for_hash(value, asset_version)
    return normalize_scalar_for_hash(value)


def hash_inputs(inputs: dict[str, Any], *, asset_version=None) -> str:
    normalized = normalize_for_hash(inputs, asset_version)
    payload = to_stable_json_bytes(normalized)
    return hashlib.md5(payload).hexdigest()
