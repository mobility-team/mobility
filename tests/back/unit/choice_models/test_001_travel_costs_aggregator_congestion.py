from batch_test_support import resolve_for_test
from types import SimpleNamespace

import pandas as pd
import polars as pl
import pytest
from pydantic import BaseModel

from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.resolver import asset_resolution_context
from mobility.transport.costs.od_flows_asset import VehicleODFlowsAsset
from mobility.transport.costs.road_flow_manager import RoadFlowManager


class _PersonODFlowsAsset(InMemoryAsset):
    def __init__(self, *, source_key: str, flows: pl.DataFrame):
        self.flows = flows
        super().__init__({"source_key": source_key})

    def _resolve(self, resolver):
        return self.flows


class _FakeModeParameters(BaseModel):
    name: str
    congestion: bool
    persons_per_vehicle: float = 2.0


def test_vehicle_flows_have_stable_values_and_order(project_dir):
    flows = pl.DataFrame({
        "from": [2, 1, 1, 1, 1],
        "to": [3, 2, 2, 2, 2],
        "mode": ["car", "car", "car", "car", "car"],
        "flow_volume": [3.0, 1e16, 1.0, 1.0, 2.0],
    })
    result = []
    for index, rows in enumerate([flows, flows.reverse()]):
        person_flows = _PersonODFlowsAsset(source_key=str(index), flows=rows)
        vehicle_flows = VehicleODFlowsAsset(
            person_od_flows_by_mode=person_flows,
            road_flow_parameters=[{"mode_name": "car", "vehicles_per_person": 1.0}],
        )
        with asset_resolution_context():
            result.append(pl.read_parquet(resolve_for_test(vehicle_flows)))

    assert result[0].equals(result[1])
    assert result[0].select("from", "to").rows() == [(1, 2), (2, 3)]
    assert result[0]["vehicle_volume"].to_list() == [1e16 + 4.0, 3.0]


def _make_mode(*, name: str, congestion: bool, persons_per_vehicle: float = 2.0):
    return SimpleNamespace(
        inputs={
            "parameters": _FakeModeParameters(
                name=name,
                congestion=congestion,
                persons_per_vehicle=persons_per_vehicle,
            ),
            "generalized_cost": name,
        }
    )


def test_vehicle_od_flows_share_when_upstream_person_flows_are_the_same(project_dir):
    flows = pl.DataFrame(
        {
            "from": [1],
            "to": [2],
            "mode": ["car"],
            "flow_volume": [10.0],
        }
    )
    first_person_flows = _PersonODFlowsAsset(source_key="same-upstream", flows=flows)
    second_person_flows = _PersonODFlowsAsset(source_key="same-upstream", flows=flows)

    first_vehicle_flows = VehicleODFlowsAsset(
        person_od_flows_by_mode=first_person_flows,
        road_flow_parameters=[{"mode_name": "car", "vehicles_per_person": 1.0}],
    )
    second_vehicle_flows = VehicleODFlowsAsset(
        person_od_flows_by_mode=second_person_flows,
        road_flow_parameters=[{"mode_name": "car", "vehicles_per_person": 1.0}],
    )

    assert first_vehicle_flows.inputs_hash == second_vehicle_flows.inputs_hash


def test_vehicle_od_flows_reuse_file_after_value_is_released(project_dir, monkeypatch):
    flows = pl.DataFrame({"from": [1], "to": [2], "mode": ["car"], "flow_volume": [10.0]})
    asset = VehicleODFlowsAsset(
        person_od_flows_by_mode=_PersonODFlowsAsset(source_key="same", flows=flows),
        road_flow_parameters=[{"mode_name": "car", "vehicles_per_person": 1.0}],
    )
    with asset_resolution_context() as resolver:
        first_path = resolve_for_test(asset)
        resolver.release_in_memory_asset(asset)

        def unexpected_write(*args, **kwargs):
            raise AssertionError("Existing temporary flows should not be overwritten.")

        monkeypatch.setattr(pd.DataFrame, "to_parquet", unexpected_write)
        assert resolve_for_test(asset) == first_path
        assert pl.read_parquet(first_path)["vehicle_volume"].to_list() == [10.0]


@pytest.mark.parametrize("limit", [None, "10000000"])
def test_vehicle_od_flows_retry_after_failed_write(project_dir, monkeypatch, limit):
    if limit is None:
        monkeypatch.delenv("MOBILITY_TEMPORARY_DISK_LIMIT_BYTES", raising=False)
    else:
        monkeypatch.setenv("MOBILITY_TEMPORARY_DISK_LIMIT_BYTES", limit)
    flows = pl.DataFrame({"from": [1], "to": [2], "mode": ["car"], "flow_volume": [10.0]})
    asset = VehicleODFlowsAsset(
        person_od_flows_by_mode=_PersonODFlowsAsset(source_key="retry", flows=flows),
        road_flow_parameters=[{"mode_name": "car", "vehicles_per_person": 1.0}],
    )
    with asset_resolution_context():
        def partial_write(frame, file, **kwargs):
            file.write(b"partial parquet")
            raise OSError("write failed")

        with monkeypatch.context() as patch:
            patch.setattr(pd.DataFrame, "to_parquet", partial_write)
            with pytest.raises(OSError, match="write failed"):
                resolve_for_test(asset)
        assert not asset.cache_path.exists()
        assert pl.read_parquet(resolve_for_test(asset))["vehicle_volume"].to_list() == [10.0]


def test_vehicle_od_flows_do_not_share_by_flow_content_only(project_dir):
    flows = pl.DataFrame(
        {
            "from": [1],
            "to": [2],
            "mode": ["car"],
            "flow_volume": [10.0],
        }
    )
    baseline_person_flows = _PersonODFlowsAsset(source_key="baseline", flows=flows)
    project_person_flows = _PersonODFlowsAsset(source_key="project", flows=flows)

    baseline_vehicle_flows = VehicleODFlowsAsset(
        person_od_flows_by_mode=baseline_person_flows,
        road_flow_parameters=[{"mode_name": "car", "vehicles_per_person": 1.0}],
    )
    project_vehicle_flows = VehicleODFlowsAsset(
        person_od_flows_by_mode=project_person_flows,
        road_flow_parameters=[{"mode_name": "car", "vehicles_per_person": 1.0}],
    )

    assert baseline_vehicle_flows.inputs_hash != project_vehicle_flows.inputs_hash


def test_road_flow_manager_uses_one_shared_road_flow_asset_for_car_and_carpool(
    project_dir,
):
    transport_costs = SimpleNamespace(
        modes=[
            _make_mode(name="car", congestion=True),
            _make_mode(name="carpool", congestion=True, persons_per_vehicle=2.0),
            _make_mode(name="walk", congestion=False),
        ]
    )
    person_flows = _PersonODFlowsAsset(
        source_key="iteration-1",
        flows=pl.DataFrame(
            {
                "from": [1, 1],
                "to": [2, 2],
                "mode": ["car", "carpool"],
                "flow_volume": [10.0, 4.0],
            }
        ),
    )

    with asset_resolution_context():
        road_flow_asset = RoadFlowManager(transport_costs).build(person_flows)
        road_flows = pd.read_parquet(resolve_for_test(road_flow_asset))

    assert road_flow_asset is not None
    assert road_flows["vehicle_volume"].tolist() == [12.0]
