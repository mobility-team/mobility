import pytest

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.resolver import asset_resolution_context


def test_asset_resolution_requires_an_execution_context():
    class ConcreteAsset(Asset):
        def _resolve(self, resolver):
            return "ok"

    asset = ConcreteAsset({"foo": 1})
    assert not hasattr(asset, "get")
    with pytest.raises(RuntimeError, match="only be resolved during batch execution"):
        asset._get()
    with asset_resolution_context():
        assert asset._get() == "ok"
