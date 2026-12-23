from batch_test_support import resolve_for_test
import importlib.util
import json
from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pytest
from shapely.geometry import Point

from mobility.spatial.admin_datasets import AdminExpressDataset
from mobility.spatial.osm.geofabrik_regions import GeofabrikRegions
from mobility.spatial.osm.geofabrik_extract import GeofabrikExtract

spec = importlib.util.spec_from_file_location(
    "ci_input_bundle", Path(__file__).resolve().parents[3] / ".github/scripts/ci_input_bundle.py"
)
bundle_script = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bundle_script)


def test_bundle_restores_a_usable_cache_without_downloading(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(source))
    asset = GeofabrikRegions()
    gpd.GeoDataFrame(
        {"url": [url.removesuffix(".poly") + "-260101.osm.pbf" for url in asset.inputs["boundary_urls"]]},
        geometry=[Point(i, i) for i in range(23)], crs=4326,
    ).to_file(asset.cache_path)
    asset.update_hash(asset.inputs_hash)
    archive = tmp_path / "bundle.zip"
    extract_file = tmp_path / "limousin.osm.pbf"
    extract_file.write_bytes(b"fixture extract")
    admin_express = tmp_path / "admin-express.7z"
    admin_express.write_bytes(b"fixture administrative boundaries")
    monkeypatch.setattr(bundle_script, "ADMIN_EXPRESS_SHA256", bundle_script.digest(admin_express.read_bytes()))
    limoges_gtfs = tmp_path / "limoges.zip"
    limoges_gtfs.write_bytes(b"fixture timetable")
    monkeypatch.setattr(bundle_script, "LIMOGES_GTFS_SHA256", bundle_script.digest(limoges_gtfs.read_bytes()))
    bundle_script.create(archive, source, extract_file, admin_express=admin_express, limoges_gtfs=limoges_gtfs)

    destination = tmp_path / "destination"
    bundle_script.restore(archive, destination)
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(destination))
    monkeypatch.setattr(GeofabrikRegions, "create_and_get_asset", lambda self: pytest.fail("Downloaded"))
    restored = GeofabrikRegions()
    assert not restored.is_update_needed()
    assert len(resolve_for_test(restored)) == 23
    monkeypatch.setattr(GeofabrikExtract, "create_and_get_asset", lambda self: pytest.fail("Downloaded"))
    extract = GeofabrikExtract(bundle_script.EXTRACT_URL)
    assert not extract.is_update_needed()
    assert resolve_for_test(extract).read_bytes() == b"fixture extract"
    assert AdminExpressDataset().archive_path.read_bytes() == admin_express.read_bytes()
    assert (destination / bundle_script.LIMOGES_GTFS_NAME).read_bytes() == limoges_gtfs.read_bytes()


def test_bundle_rejects_incompatible_identity(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    archive = tmp_path / "bundle.zip"
    with ZipFile(archive, "w") as bundle:
        bundle.writestr("manifest.json", json.dumps({"format": 1, "inputs_hash": "wrong"}))
    with pytest.raises(ValueError, match="incompatible"):
        bundle_script.restore(archive, tmp_path / "destination")
