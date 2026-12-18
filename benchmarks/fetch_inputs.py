"""Download the selected sources and record a benchmark input snapshot."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile

import mobility

from benchmarks.cache import file_sha256, input_path
from benchmarks.cases.sources import CASE_SOURCES, COMMON_SOURCES
from mobility.config import setup_ssl_truststore
from mobility.runtime.io.download_file import download_file
from mobility.spatial.osm.geofabrik_extract import GeofabrikExtract


CI_RESTORE = Path(__file__).resolve().parents[1] / ".github" / "scripts" / "ci_input_bundle.py"


def _download_extract(source, package):
    # Resolve the cache name and marker using the Mobility revision in this checkout.
    previous = os.environ.get("MOBILITY_PACKAGE_DATA_FOLDER")
    os.environ["MOBILITY_PACKAGE_DATA_FOLDER"] = str(package)
    try:
        extract = GeofabrikExtract(source)
        if extract.cache_path.exists():
            raise FileExistsError(f"Benchmark input already staged: {extract.cache_path}")
        mobility.batch(extract=mobility.outputs.asset(extract)).compute()
        return [extract.cache_path, extract.hash_path]
    finally:
        if previous is None:
            os.environ.pop("MOBILITY_PACKAGE_DATA_FOLDER", None)
        else:
            os.environ["MOBILITY_PACKAGE_DATA_FOLDER"] = previous


def _copy_input(source, destination):
    if destination.exists():
        raise FileExistsError(f"Benchmark input already staged: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)


def _stage_archive_members(download, output, folder, members):
    paths = []
    with ZipFile(download) as archive:
        for member in members:
            destination = output / input_path(f"{folder.as_posix()}/{member}")
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(member) as source, destination.open("xb") as file:
                shutil.copyfileobj(source, file)
            paths.append(destination)
    return paths


def fetch_inputs(case_name: str, output: Path, recipe_path: Path | None = None) -> None:
    """Record the actual source checksums in a new bundle for this case."""
    if recipe_path is None:
        common, cases = COMMON_SOURCES, CASE_SOURCES
    else:
        recipe = json.loads(recipe_path.read_text(encoding="utf-8"))
        if recipe.get("format") != 2:
            raise ValueError(f"Unsupported input recipe format in {recipe_path}.")
        common, cases = recipe.get("common", []), recipe.get("cases", {})
    if case_name not in cases:
        raise ValueError(f"No input sources for case {case_name!r}.")
    entries = common + cases[case_name]
    output = output.resolve()
    output.mkdir(parents=True)

    snapshots = []
    package = output / "package"
    try:
        with TemporaryDirectory(prefix="mobility-fetch-") as temp:
            for index, entry in enumerate(entries):
                source = entry["source"]
                if not isinstance(source, str) or not source.startswith("https://"):
                    raise ValueError(f"Benchmark sources require an HTTPS URL: {source!r}.")
                kind = entry.get("kind", "file")
                if kind == "geofabrik_extract":
                    paths = _download_extract(source, package)
                elif kind == "ci_bundle":
                    download = download_file(source, Path(temp) / f"source-{index}")
                    # The standard restore validates the release manifest and cache identities.
                    restored = Path(temp) / f"restored-{index}"
                    subprocess.run([sys.executable, str(CI_RESTORE), "restore", str(download), str(restored)], check=True)
                    paths = []
                    for file in sorted(restored.rglob("*")):
                        if file.is_file():
                            if entry.get("regions_only") and not file.name.endswith((
                                "-geofabrik_regions.gpkg", "-geofabrik_regions.inputs-hash",
                            )):
                                continue
                            destination = package / file.relative_to(restored)
                            _copy_input(file, destination)
                            paths.append(destination)
                elif kind == "file":
                    destination = input_path(entry["path"])
                    download = download_file(source, Path(temp) / f"source-{index}")
                    _copy_input(download, output / destination)
                    paths = [output / destination]
                    if members := entry.get("archive_members"):
                        paths.extend(_stage_archive_members(download, output, destination.parent, members))
                else:
                    raise ValueError(f"Unknown benchmark source kind {kind!r} for {source}.")
                snapshots.extend(
                    {"path": path.relative_to(output).as_posix(), "source": source, "sha256": file_sha256(path)}
                    for path in paths
                )

        (output / "manifest.json").write_text(
            json.dumps({"format": 1, "cases": {case_name: snapshots}}, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    except Exception:
        shutil.rmtree(output, ignore_errors=True)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", required=True, help="Name in the input recipe")
    parser.add_argument("--output", type=Path, required=True, help="New input bundle directory")
    parser.add_argument("--recipe", type=Path, help="Optional JSON recipe replacing the default source list")
    parser.add_argument("--use-truststore", action="store_true", help="Use the machine's TLS certificate store")
    args = parser.parse_args()
    try:
        setup_ssl_truststore(inject_into_ssl=args.use_truststore)
        fetch_inputs(args.case, args.output, args.recipe)
    except (OSError, ValueError, KeyError, BadZipFile, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Could not prepare benchmark inputs: {error}\n")


if __name__ == "__main__":
    main()
