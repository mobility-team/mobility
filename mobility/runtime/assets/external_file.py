"""User-owned file dependencies and their metadata versions."""

import os
from pathlib import Path

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.context import current_bindings, current_resolver
from mobility.runtime.assets.graph import build_asset_graph_from_roots
from mobility.runtime.assets.planning import is_planning
from mobility.runtime.parameter_values import iter_parameter_alternatives
from mobility.runtime.project_cache import _registry_for_project_folder


def declare_external_files(value):
    """Protect each distinct path declared in a scenario or sensitivity value."""
    sources = {}
    for item in iter_parameter_alternatives(value):
        if isinstance(item, (str, Path)):
            key = os.path.normcase(os.path.abspath(os.fspath(item)))
            if key not in sources:
                sources[key] = ExternalFile(item)
    return tuple(sources.values())


def select_external_file(path, declarations=(), existing=None):
    """Select a declaration and bind it when its metadata is available."""
    absolute = Path(os.path.abspath(os.fspath(path)))
    source = existing if existing is not None and existing.path == absolute else None
    if source is None:
        source = next((item for item in declarations if item.path == absolute), None)
    if source is None:
        source = ExternalFile(path)
    if source.path.is_file() or is_planning() or current_resolver.get() is not None:
        return source.bind_for_execution()
    return source


def bound_sources(assets):
    """Find bound source nodes through the standard asset dependency graph."""
    graph = build_asset_graph_from_roots(list(assets), include_node_data=False)
    return tuple(node for node in graph if isinstance(node, ExternalFile))


class ExternalFile(Asset):
    """A file Mobility reads but does not own or delete.

    A declaration is bound to a metadata snapshot before planning. File bytes
    are not read to detect changes; size and modification time are an
    approximation and can miss edits that preserve both.
    """

    _SHAPEFILE_SUFFIXES = frozenset({".shp", ".shx", ".dbf", ".prj", ".cpg", ".qix", ".sbn", ".sbx"})

    def __init__(self, path, *, snapshot=None):
        self.path = Path(os.path.abspath(os.fspath(path)))
        self.snapshot = snapshot
        super().__init__({"source_path": str(self.path), "version": 1, "snapshot": snapshot})
        project = os.environ.get("MOBILITY_PROJECT_DATA_FOLDER")
        if snapshot is None and project and not is_planning():
            try:
                self.path.resolve().relative_to(Path(project).resolve())
            except ValueError:
                pass
            else:
                _registry_for_project_folder(Path(project)).add_protected_source_group(self.path)

    def _metadata(self):
        path = self.path
        if path.suffix.lower() == ".gpkg":
            for suffix in ("-wal", "-shm"):
                if Path(str(path) + suffix).exists():
                    raise ValueError(
                        f"GeoPackage {path} has an active or leftover {suffix} file. "
                        "Save and close it in the editing application, then retry."
                    )
        if not path.is_file():
            raise FileNotFoundError(f"External input file is missing or not a regular file: {path}")
        if not os.access(path, os.R_OK):
            raise PermissionError(f"External input file is not readable: {path}")
        paths = [path]
        if path.suffix.lower() == ".shp":
            paths = [item for item in path.parent.iterdir()
                     if item.stem.lower() == path.stem.lower()
                     and item.suffix.lower() in self._SHAPEFILE_SUFFIXES
                     and item.is_file()]
        records = []
        for item in sorted(paths, key=lambda value: os.path.normcase(str(value))):
            try:
                stat = item.stat()
            except OSError as exc:
                raise OSError(f"Cannot inspect external input {item}: {exc}") from exc
            records.append((str(item), str(item.resolve()), stat.st_size, stat.st_mtime_ns))
        return tuple(records)

    def bind_for_execution(self):
        """Return a new source bound to the current file metadata."""
        sources = current_bindings.get()
        key = (ExternalFile, os.path.normcase(str(self.path)))
        if sources is not None and key in sources:
            return sources[key]
        bound = ExternalFile(self.path, snapshot=self._metadata())
        if sources is not None:
            sources[key] = bound
        return bound

    def check_unchanged(self):
        """Reject publication if the source changed after it was bound."""
        if self.snapshot is None:
            raise RuntimeError("An external input must be bound before it is checked.")
        if self._metadata() != self.snapshot:
            raise RuntimeError(f"External input changed during execution: {self.path}")

    def effective_inputs_hash(self):
        """Return the file identity selected for this execution."""
        return self.bind_for_execution().inputs_hash

    def validate_for_reuse(self):
        """Check the file before a dependent artifact is reused or published."""
        source = self.bind_for_execution() if current_bindings.get() is not None else self
        source.check_unchanged()

    def _resolve(self, resolver, *args, **kwargs):
        if current_bindings.get() is not None:
            source = self.bind_for_execution()
            source.check_unchanged()
            return source.path
        if self.snapshot is None:
            return self.bind_for_execution().path
        self.check_unchanged()
        return self.path
