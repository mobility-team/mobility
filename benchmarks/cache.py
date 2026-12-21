"""Stage checksum-verified source files for one benchmark repetition."""

import hashlib
import json
from pathlib import Path
import re
import shutil


INPUT_FOLDERS = ("package", "project", "inputs")


def input_path(path):
    """Validate a relative path used for an input snapshot."""
    parts = path.split("/") if isinstance(path, str) else []
    if (len(parts) < 2 or parts[0] not in INPUT_FOLDERS
            or any(part in {"", ".", ".."} or "\\" in part or ":" in part for part in parts)):
        raise ValueError(f"Invalid snapshot file path {path!r}.")
    return Path(*parts)


def file_sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def stage_inputs(bundle: Path, case_name: str, run_dir: Path) -> dict:
    """Copy the snapshot files for a case into three new, isolated data folders.

    Bundle paths start with ``package``, ``project`` or ``inputs`` and are
    relative to both the source bundle and the run directory. The caller adds
    prepared assets for fresh runs and primes completed results for warm runs.
    """
    bundle = bundle.resolve()
    run_dir = run_dir.resolve()
    manifest_path = bundle / "manifest.json"
    with manifest_path.open(encoding="utf-8") as source:
        manifest = json.load(source)
    if not isinstance(manifest, dict) or manifest.get("format") != 1:
        raise ValueError(f"Unsupported benchmark input manifest format in {manifest_path}.")
    cases = manifest.get("cases")
    files = cases.get(case_name) if isinstance(cases, dict) else None
    if not isinstance(files, list) or not files:
        raise ValueError(f"No snapshot files for case {case_name!r} in {manifest_path}.")

    sources = {}
    provenance = {}
    seen_paths = set()
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError(f"Invalid snapshot file entry for case {case_name!r} in {manifest_path}.")
        path = entry.get("path")
        relative = input_path(path)
        if path.casefold() in seen_paths:
            raise ValueError(f"Duplicate snapshot file path {path!r} in {manifest_path}.")
        sha256, source = entry.get("sha256"), entry.get("source")
        if (not isinstance(sha256, str) or re.fullmatch(r"[0-9a-f]{64}", sha256) is None
                or not isinstance(source, str) or not source.strip()):
            raise ValueError(f"Snapshot file {path!r} needs a SHA-256 checksum and a source in {manifest_path}.")
        source_path = (bundle / relative).resolve()
        if not source_path.is_relative_to(bundle):
            raise ValueError(f"Snapshot file {path!r} points outside the bundle {bundle}.")
        if not source_path.is_file():
            raise FileNotFoundError(f"Missing snapshot file {path!r} in benchmark bundle {bundle}.")
        seen_paths.add(path.casefold())
        sources[path] = {"sha256": sha256, "source": source}
        if relative.suffix != ".inputs-hash":
            # Mobility's native cache identity can change without a change in source bytes.
            logical_path = path
            if (relative.parent == Path("package") and relative.name.endswith("-geofabrik_regions.gpkg")
                    or relative.parent == Path("package/osm") and relative.name.endswith(".osm.pbf")):
                logical_path = relative.with_name(re.sub(r"^[0-9a-f]{32}-", "", relative.name)).as_posix()
            if logical_path in provenance:
                raise ValueError(f"Duplicate benchmark source {logical_path!r} in {manifest_path}.")
            provenance[logical_path] = sources[path]

    run_dir.mkdir(parents=True, exist_ok=True)
    if any((run_dir / folder).exists() or (run_dir / folder).is_symlink() for folder in INPUT_FOLDERS):
        raise FileExistsError(f"Benchmark data folders already exist in {run_dir}. Use a new run directory.")

    # Verify the exact bytes that the worker will read before it starts.
    # Copy to the final paths because Windows can lock newly copied directories.
    created = []
    try:
        for folder in INPUT_FOLDERS:
            path = run_dir / folder
            path.mkdir()
            created.append(path)
        for path, metadata in sources.items():
            destination = run_dir / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(bundle / path, destination)
            if file_sha256(destination) != metadata["sha256"]:
                raise ValueError(f"Checksum mismatch for snapshot file {path!r} in {bundle}.")
    except (OSError, ValueError):
        for path in created:
            shutil.rmtree(path, ignore_errors=True)
        raise
    return provenance
