from pathlib import Path
from mobility.runtime.assets.asset import Asset

def test_asset_in_inputs_uses_child_input_hash(tmp_path):
    class ChildAsset(Asset):
        def __init__(self, child_hash_value: str):
            super().__init__({"child_value": child_hash_value})

        def _resolve(self, resolver):
            return None

        def get_cached_hash(self):
            raise AssertionError("Hashing inputs must not read the disk cache")

    class ParentAsset(Asset):
        def _resolve(self, resolver):
            return None

    child_a = ChildAsset("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    child_b = ChildAsset("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")

    parent_with_a = ParentAsset({"child": child_a, "p": 1})
    parent_with_a_again = ParentAsset({"child": child_a, "p": 1})
    parent_with_b = ParentAsset({"child": child_b, "p": 1})

    assert parent_with_a.inputs_hash == parent_with_a_again.inputs_hash

    assert parent_with_a.inputs_hash != parent_with_b.inputs_hash
