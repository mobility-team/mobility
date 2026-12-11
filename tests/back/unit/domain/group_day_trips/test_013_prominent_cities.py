import geopandas as gpd
import polars as pl
from shapely.geometry import Point

from mobility.reports import prominent_cities


def test_get_prominent_cities_accepts_small_study_area():
    plan_steps = pl.DataFrame(
        {
            "from": [1, 2, 3, 4, 5, 6],
            "n_persons": [60.0, 50.0, 40.0, 30.0, 20.0, 10.0],
        }
    )
    transport_zones = gpd.GeoDataFrame(
        {
            "transport_zone_id": [1, 2, 3, 4, 5, 6],
            "local_admin_unit_id": [f"city-{i}" for i in range(1, 7)],
        },
        geometry=[Point(i * 5000, 0) for i in range(6)], crs="EPSG:3035",
    )
    study_area = gpd.GeoDataFrame(
        {
            "local_admin_unit_id": [f"city-{i}" for i in range(1, 7)],
            "local_admin_unit_name": [f"City {i}" for i in range(1, 7)],
        },
        geometry=[Point(i * 5000, 0) for i in range(6)], crs="EPSG:3035",
    )
    labels = prominent_cities(plan_steps, transport_zones, study_area, n_cities=20)

    assert labels.shape[0] <= study_area.shape[0]
    assert labels.crs == study_area.crs
    assert {
        "local_admin_unit_id",
        "local_admin_unit_name",
        "prominence",
        "x",
        "y",
    }.issubset(labels.columns)


def test_prominent_cities_with_batch_results(tmp_path, monkeypatch):
    import mobility
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    zones = gpd.GeoDataFrame({"transport_zone_id": [1], "local_admin_unit_id": ["a"]},
                             geometry=[Point(0, 0)], crs="EPSG:3035")
    area = gpd.GeoDataFrame({"local_admin_unit_id": ["a"], "local_admin_unit_name": ["A"]},
                            geometry=[Point(0, 0)], crs="EPSG:3035")

    class Value(InMemoryAsset):
        def __init__(self, name, value):
            super().__init__({"name": name})
            self.value = value

        def create_and_get_asset(self):
            return self.value

    batch = mobility.batch(
        rows=mobility.outputs.asset(Value("rows", pl.DataFrame({"from": [1], "n_persons": [2.0]}).lazy())),
        zones=mobility.outputs.asset(Value("zones", zones)),
        area=mobility.outputs.asset(Value("area", area)),
    )
    results = batch.compute()
    try:
        labels = mobility.reports.prominent_cities(results["rows"], results["zones"], results["area"])
        assert labels["local_admin_unit_name"].tolist() == ["A"]
    finally:
        results["rows"].close()
