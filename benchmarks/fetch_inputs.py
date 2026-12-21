"""Capture the source files used by a benchmark case through Mobility's normal downloads."""

import argparse
import gc
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Lock

import mobility

from benchmarks.cache import INPUT_FOLDERS
from benchmarks.cases import CASES
from mobility.config import setup_ssl_truststore
from mobility.spatial.osm.geofabrik_regions import GeofabrikRegions


CI_RESTORE = Path(__file__).resolve().parents[1] / ".github" / "scripts" / "ci_input_bundle.py"


def file_sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def fetch_inputs(case_name: str, output: Path, *, gtfs_file: Path | None = None, ci_bundle: Path | None = None) -> None:
    """Run the case once outside measurement and retain its downloaded sources."""
    case = CASES[case_name]
    timetable_name = getattr(case, "GTFS_FILENAME", None)
    if timetable_name and gtfs_file is None:
        raise ValueError(f"Case {case_name!r} needs a local GTFS archive supplied with --gtfs-file.")
    if gtfs_file is not None and not timetable_name:
        raise ValueError(f"Case {case_name!r} does not use a local GTFS archive.")

    output = output.resolve()
    output.mkdir(parents=True)
    previous_environment = os.environ.copy()
    try:
        # Windows can hold temporary SQLite files open until their connections are collected.
        with TemporaryDirectory(prefix="mobility-fetch-", ignore_cleanup_errors=True) as temp:
            scratch = Path(temp).resolve()
            package, project, inputs = (scratch / folder for folder in INPUT_FOLDERS)
            for directory in (package, project, inputs):
                directory.mkdir()
            captured = {}
            lock = Lock()
            recording = False

            def capture(source, path):
                source_path = Path(path).resolve()
                if not source_path.is_relative_to(scratch):
                    return
                relative = source_path.relative_to(scratch)
                if not relative.parts or relative.parts[0] not in INPUT_FOLDERS:
                    return
                # Some adapters delete or replace downloaded archives after parsing them.
                with lock:
                    if relative not in captured:
                        saved = output / relative
                        saved.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(source_path, saved)
                        captured[relative] = {"source": str(source), "sha256": file_sha256(saved)}

            def record_download(event, arguments):
                if recording and event == "mobility.download_file":
                    capture(*arguments)

            region_source = "Geofabrik region boundaries"
            if ci_bundle is not None:
                subprocess.run([sys.executable, str(CI_RESTORE), "restore", str(ci_bundle.resolve()), str(package)],
                               check=True)
                region_source += f" from Mobility CI bundle SHA-256 {file_sha256(ci_bundle)}"
            if gtfs_file is not None:
                timetable = inputs / timetable_name
                shutil.copyfile(gtfs_file, timetable)
                capture(f"Local GTFS archive {gtfs_file.name}", timetable)

            mobility.set_params(
                package_data_folder_path=package,
                project_data_folder_path=project,
                r_packages=False,
                track_project_cache=False,
                logging_level="WARNING",
            )
            # Hooks cannot be removed, so enable capture only during this case run.
            sys.addaudithook(record_download)
            recording = True
            try:
                batch, _ = case.build_case(inputs)
                batch.compute()
            finally:
                recording = False

            # The region asset reads boundary responses directly, without download_file.
            regions = GeofabrikRegions()
            if not regions.is_update_needed():
                for path in (regions.cache_path, regions.hash_path):
                    capture(region_source, path)

            if not captured:
                raise ValueError(f"Case {case_name!r} did not use any capturable source files.")
            entries = [{"path": path.as_posix(), **data} for path, data in sorted(captured.items())]
            (output / "manifest.json").write_text(
                json.dumps({"format": 1, "cases": {case_name: entries}}, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            gc.collect()
    except Exception:
        shutil.rmtree(output, ignore_errors=True)
        raise
    finally:
        for key in os.environ.keys() - previous_environment.keys():
            del os.environ[key]
        os.environ.update(previous_environment)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, required=True)
    parser.add_argument("--output", type=Path, required=True, help="New input bundle directory")
    parser.add_argument("--gtfs-file", type=Path, help="Local GTFS archive for a transit case")
    parser.add_argument("--ci-bundle", type=Path, help="Optional local Mobility CI input archive")
    parser.add_argument("--use-truststore", action="store_true", help="Use the machine's TLS certificate store")
    args = parser.parse_args()
    try:
        setup_ssl_truststore(inject_into_ssl=args.use_truststore)
        fetch_inputs(args.case, args.output, gtfs_file=args.gtfs_file, ci_bundle=args.ci_bundle)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Could not prepare benchmark inputs: {error}\n")


if __name__ == "__main__":
    main()
