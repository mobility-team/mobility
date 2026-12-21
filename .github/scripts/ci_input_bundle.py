"""Create and restore the small, versioned CI input bundle."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
from zipfile import ZIP_DEFLATED, ZipFile

import geopandas as gpd

from mobility.runtime.assets.input_hashing import hash_inputs
from mobility.spatial.admin_datasets import AdminExpressDataset
from mobility.spatial.osm.geofabrik_regions import GeofabrikRegions
from mobility.spatial.osm.geofabrik_extract import GeofabrikExtract

EXTRACT_DATE = "260101"
EXTRACT_URL = "https://download.geofabrik.de/europe/france/limousin/limousin-260101.osm.pbf"
ADMIN_EXPRESS_NAME = f"ign/admin-express/{AdminExpressDataset.archive_name}"
ADMIN_EXPRESS_SHA256 = "569bdf58f51065e3a22334c8022d7818f1b5d3d02633d99cf3c2f0f02260975e"
LIMOGES_GTFS_NAME = "gtfs/limoges-20261120.zip"
LIMOGES_GTFS_SOURCE = "https://transport.data.gouv.fr/resources/82348"
LIMOGES_GTFS_SHA256 = "3e38a0cbfba15d06ea202892d4942e33cfff09b7f1b78d14f8cce242ead8d87d"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def asset_in(directory):
    os.environ["MOBILITY_PACKAGE_DATA_FOLDER"] = str(directory)
    return GeofabrikRegions(extract_date=EXTRACT_DATE)


def validate_regions(path):
    regions = gpd.read_file(path)
    if len(regions) != 23 or regions.geometry.isna().any() or regions.geometry.is_empty.any():
        raise ValueError("Expected 23 nonempty Geofabrik region boundaries")
    if not regions["url"].str.endswith(f"-{EXTRACT_DATE}.osm.pbf").all():
        raise ValueError("Unexpected Geofabrik extract URLs")


def create(output, source_cache=None, osm_extract=None, admin_express=None, limoges_gtfs=None):
    # Generate in a fresh directory: do not accidentally package stale local data.
    with tempfile.TemporaryDirectory() as temp:
        asset = asset_in(temp)
        if source_cache is None:
            asset.get()
            provenance = "Fresh download from Geofabrik"
        else:
            source = Path(source_cache)
            source_file = source / asset.cache_path.name
            source_marker = source / asset.hash_path.name
            if source_marker.read_text().strip() != asset.inputs_hash:
                raise ValueError("Source cache marker does not match")
            asset.cache_path.write_bytes(source_file.read_bytes())
            provenance = "Existing Mobility cache; source download date unknown"
        validate_regions(asset.cache_path)
        data = asset.cache_path.read_bytes()
        # The bundled marker is written only after validating the input data.
        marker = asset.inputs_hash.encode("utf-8")
        manifest = {
            "format": 1,
            "created_utc": datetime.now(timezone.utc).isoformat(),
            "asset": "GeofabrikRegions",
            "extract_date": EXTRACT_DATE,
            "inputs_hash": asset.inputs_hash,
            "files": {asset.cache_path.name: digest(data), asset.hash_path.name: digest(marker)},
            "source": "https://download.geofabrik.de/europe/",
            "provenance": provenance,
        }
        files = {asset.cache_path.name: data, asset.hash_path.name: marker}
        if osm_extract is not None:
            extract = GeofabrikExtract(EXTRACT_URL)
            extract_name = "osm/" + extract.cache_path.name
            extract_marker = "osm/" + extract.hash_path.name
            files[extract_name] = Path(osm_extract).read_bytes()
            files[extract_marker] = extract.inputs_hash.encode("utf-8")
            manifest["osm_url"] = EXTRACT_URL
            manifest["files"].update({name: digest(files[name]) for name in (extract_name, extract_marker)})
        if admin_express is not None:
            data = Path(admin_express).read_bytes()
            if digest(data) != ADMIN_EXPRESS_SHA256:
                raise ValueError("Unexpected ADMIN EXPRESS archive")
            files[ADMIN_EXPRESS_NAME] = data
            manifest["files"][ADMIN_EXPRESS_NAME] = ADMIN_EXPRESS_SHA256
            manifest["admin_express_url"] = AdminExpressDataset.url
        if limoges_gtfs is not None:
            data = Path(limoges_gtfs).read_bytes()
            if digest(data) != LIMOGES_GTFS_SHA256:
                raise ValueError("Unexpected Limoges GTFS archive")
            files[LIMOGES_GTFS_NAME] = data
            manifest["files"][LIMOGES_GTFS_NAME] = LIMOGES_GTFS_SHA256
            manifest["limoges_gtfs_source"] = LIMOGES_GTFS_SOURCE
        with ZipFile(output, "w", ZIP_DEFLATED) as bundle:
            bundle.writestr("manifest.json", json.dumps(manifest, indent=2) + "\n")
            for name, content in files.items():
                bundle.writestr(name, content)
    print(f"Created {output}")


def restore(bundle_path, destination):
    destination = Path(destination)
    with tempfile.TemporaryDirectory() as temp, ZipFile(bundle_path) as bundle:
        asset = asset_in(temp)
        manifest = json.loads(bundle.read("manifest.json"))
        regions_name, regions_marker = asset.cache_path.name, asset.hash_path.name
        restored_regions_name, restored_regions_marker = regions_name, regions_marker
        legacy_hash = hash_inputs({"extract_date": EXTRACT_DATE, "version": "2"})
        legacy = manifest.get("inputs_hash") == legacy_hash
        if legacy:
            regions_name = f"{legacy_hash}-geofabrik_regions.gpkg"
            regions_marker = f"{legacy_hash}-geofabrik_regions.inputs-hash"
        elif manifest.get("inputs_hash") != asset.inputs_hash:
            raise ValueError("Input bundle is incompatible with this Mobility version")
        expected = {regions_name, regions_marker}
        if manifest.get("admin_express_url") is not None:
            if manifest["admin_express_url"] != AdminExpressDataset.url:
                raise ValueError("Input bundle ADMIN EXPRESS source is incompatible")
            expected.add(ADMIN_EXPRESS_NAME)
        if manifest.get("limoges_gtfs_source") is not None:
            if manifest["limoges_gtfs_source"] != LIMOGES_GTFS_SOURCE:
                raise ValueError("Input bundle Limoges GTFS source is incompatible")
            expected.add(LIMOGES_GTFS_NAME)
        extract = None
        if manifest.get("osm_url") is not None:
            if manifest["osm_url"] != EXTRACT_URL:
                raise ValueError("Input bundle extract URL is incompatible")
            extract = GeofabrikExtract(EXTRACT_URL)
            expected.update({"osm/" + extract.cache_path.name, "osm/" + extract.hash_path.name})
        if (manifest.get("format") != 1 or manifest.get("asset") != "GeofabrikRegions"
                or manifest.get("extract_date") != EXTRACT_DATE
                or set(manifest.get("files", {})) != expected
                or set(bundle.namelist()) != expected | {"manifest.json"}):
            raise ValueError("Input bundle is incompatible with this Mobility version")
        contents = {name: bundle.read(name) for name in expected}
        if any(digest(data) != manifest["files"][name] for name, data in contents.items()):
            raise ValueError("Input bundle checksum mismatch")
        if ADMIN_EXPRESS_NAME in contents and digest(contents[ADMIN_EXPRESS_NAME]) != ADMIN_EXPRESS_SHA256:
            raise ValueError("Input bundle ADMIN EXPRESS archive is incompatible")
        if LIMOGES_GTFS_NAME in contents and manifest["files"][LIMOGES_GTFS_NAME] != LIMOGES_GTFS_SHA256:
            raise ValueError("Input bundle Limoges GTFS archive is incompatible")
        if contents[regions_marker].decode().strip() != manifest["inputs_hash"]:
            raise ValueError("Input bundle cache marker does not match")
        if extract is not None and contents["osm/" + extract.hash_path.name].decode().strip() != extract.inputs_hash:
            raise ValueError("Input bundle extract cache marker does not match")
        candidate = Path(temp) / asset.cache_path.name
        candidate.write_bytes(contents[regions_name])
        validate_regions(candidate)
        if legacy:
            # Older releases recorded the date only. Match all extract URLs
            # before assigning the current boundary identity.
            urls = set(gpd.read_file(candidate)["url"])
            expected_urls = {
                url.removesuffix(".poly") + f"-{EXTRACT_DATE}.osm.pbf"
                for url in asset.inputs["boundary_urls"]
            }
            if urls != expected_urls:
                raise ValueError("Legacy input bundle Geofabrik URLs are incompatible")
        contents[restored_regions_name] = contents.pop(regions_name)
        contents.pop(regions_marker)
        contents[restored_regions_marker] = asset.inputs_hash.encode("utf-8")
        if ADMIN_EXPRESS_NAME in contents:
            archive_path = AdminExpressDataset().archive_path.relative_to(temp)
            contents[archive_path.as_posix()] = contents.pop(ADMIN_EXPRESS_NAME)
        destination.mkdir(parents=True, exist_ok=True)
        for name, data in contents.items():
            (destination / name).parent.mkdir(parents=True, exist_ok=True)
            (destination / name).write_bytes(data)
    print(f"Restored Geofabrik regions to {destination}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create_parser = commands.add_parser("create")
    create_parser.add_argument("bundle", type=Path)
    create_parser.add_argument("--source-cache", type=Path, help="Use a validated existing Mobility cache")
    create_parser.add_argument("--osm-extract", type=Path, help="Include the Limousin OSM extract")
    create_parser.add_argument("--admin-express", type=Path, help="Include the pinned ADMIN EXPRESS archive")
    create_parser.add_argument("--limoges-gtfs", type=Path, help="Include the pinned Limoges GTFS archive")
    restore_parser = commands.add_parser("restore")
    restore_parser.add_argument("bundle", type=Path)
    restore_parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.command == "create":
        create(args.bundle, args.source_cache, args.osm_extract, args.admin_express, args.limoges_gtfs)
    else:
        restore(args.bundle, args.destination)


if __name__ == "__main__":
    main()
