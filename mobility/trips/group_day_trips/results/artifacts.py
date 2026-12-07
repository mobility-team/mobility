"""Stage and publish explicitly requested result artifacts as one batch."""

import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable


@dataclass(frozen=True)
class ArtifactExport:
    destination: Path
    write: Callable[[Path], None]
    overwrite: bool = False


def publish_artifacts(values):
    """Publish staged exports after all result calculations have succeeded."""
    exports = []

    def collect(value):
        if isinstance(value, ArtifactExport):
            exports.append(value)
        elif isinstance(value, dict):
            for item in value.values():
                collect(item)
        elif isinstance(value, (tuple, list)):
            for item in value:
                collect(item)

    collect(values)
    if not exports:
        return values
    destinations = [item.destination.absolute() for item in exports]
    if len({destination.resolve() for destination in destinations}) != len(destinations):
        raise ValueError("Export destinations must be unique within a result batch.")
    published = []
    directories = []
    preserved = set()
    try:
        staged = []
        for item, destination in zip(exports, destinations):
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.is_dir():
                raise IsADirectoryError(f"Export destination is a directory: {destination}")
            if os.path.lexists(destination) and not item.overwrite:
                raise FileExistsError(f"Export destination already exists: {destination}")
            directory = Path(tempfile.mkdtemp(prefix=".mobility-export-", dir=destination.parent))
            directories.append(directory)
            staged_directory = directory / "staged"
            staged_directory.mkdir()
            temporary = staged_directory / destination.name
            item.write(temporary)
            if not temporary.is_file():
                raise RuntimeError(f"Export did not create its staged file: {destination}")
            staged.append((item, destination, temporary, directory / "previous"))
        try:
            for item, destination, temporary, backup in staged:
                if item.overwrite:
                    if os.path.lexists(destination):
                        if destination.is_dir():
                            raise IsADirectoryError(f"Export destination is a directory: {destination}")
                        os.replace(destination, backup)
                        published.append((destination, backup))
                        os.replace(temporary, destination)
                    else:
                        os.replace(temporary, destination)
                        published.append((destination, None))
                else:
                    # A hard link fails atomically if another writer created the destination.
                    os.link(temporary, destination)
                    published.append((destination, None))
        except BaseException as exc:
            failures = []
            for destination, backup in reversed(published):
                try:
                    if backup is not None:
                        os.replace(backup, destination)
                    elif destination.exists():
                        destination.unlink()
                except BaseException as rollback_error:
                    if backup is not None and backup.exists():
                        preserved.add(backup.parent)
                        failures.append(f"{destination}: {rollback_error}; backup retained at {backup}")
                    else:
                        failures.append(f"{destination}: {rollback_error}")
            if failures:
                raise RuntimeError("Export rollback failed for " + "; ".join(failures)) from exc
            raise
    finally:
        for directory in directories:
            if directory not in preserved:
                shutil.rmtree(directory, ignore_errors=True)

    def replace(value):
        if isinstance(value, ArtifactExport):
            return value.destination
        if isinstance(value, dict):
            return {key: replace(item) for key, item in value.items()}
        if isinstance(value, list):
            return [replace(item) for item in value]
        if isinstance(value, tuple):
            return tuple(replace(item) for item in value)
        return value

    return replace(values)
