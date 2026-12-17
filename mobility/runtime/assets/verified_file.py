"""Persist the metadata of a file whose contents were verified."""

import json
import os
import re
import tempfile
from pathlib import Path

from mobility.runtime.assets.planning import PreviewRequiresExecution, is_planning


class VerifiedFile:
    """Reuse a verified checksum while the local file metadata is unchanged."""

    def __init__(self, path, metadata_path, expected_checksum):
        self.path = Path(path)
        self.metadata_path = Path(metadata_path)
        self.expected_checksum = expected_checksum

    @classmethod
    def managed_snapshot(cls, path, expected_checksum=None):
        """Store the verified identity beside a Mobility-managed snapshot."""
        path = Path(path)
        return cls(path, path.with_name(path.name + ".verified.json"), expected_checksum)

    def fingerprint(self):
        stat = self.path.stat()
        return {"path": str(self.path.resolve()), "size": stat.st_size, "mtime_ns": stat.st_mtime_ns}

    def _metadata(self):
        try:
            value = json.loads(self.metadata_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        return value if isinstance(value, dict) else {}

    def ensure_verified(self, verify, prepare_metadata):
        """Verify a missing or outdated baseline and preserve other metadata."""
        before = self.fingerprint()
        expected = self.expected_checksum
        if self._metadata().get("verified_file") == {**before, "sha256": expected}:
            return
        if is_planning():
            raise PreviewRequiresExecution("A pinned file needs verification before cache reuse.")
        checksum = verify()
        if checksum != expected:
            raise ValueError(f"File checksum does not match the pinned value: {self.path}")
        if self.fingerprint() != before:
            raise RuntimeError(f"File changed while it was being verified: {self.path}")
        if not self.metadata_path.exists():
            prepare_metadata(checksum)
        self.record(before, checksum)

    def identify(self, verify):
        """Identify the current bytes of a managed snapshot."""
        before = self.fingerprint()
        saved = self._metadata().get("verified_file")
        checksum = saved.get("sha256") if isinstance(saved, dict) else None
        if not isinstance(checksum, str) or re.fullmatch(r"[0-9a-f]{64}", checksum) is None:
            saved, checksum = None, None
        if saved == {**before, "sha256": checksum}:
            return checksum
        if is_planning():
            raise PreviewRequiresExecution(f"A managed snapshot needs verification: {self.path}")
        actual = verify()
        if self.fingerprint() != before:
            raise RuntimeError(f"File changed while it was being verified: {self.path}")
        self.expected_checksum = actual
        self.record(before, actual)
        return actual

    def record(self, fingerprint, checksum):
        """Atomically record a successful verification without losing metadata."""
        if checksum != self.expected_checksum or self.fingerprint() != fingerprint:
            raise RuntimeError(f"Cannot record an unverified or changed file: {self.path}")
        metadata = self._metadata()
        if not metadata:
            metadata = {"sha256": checksum, "service_start_date": None, "service_end_date": None}
        metadata["verified_file"] = {**fingerprint, "sha256": checksum}
        fd, name = tempfile.mkstemp(prefix=f".{self.metadata_path.name}.", suffix=".tmp",
                                    dir=self.metadata_path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(metadata, stream, sort_keys=True)
            os.replace(name, self.metadata_path)
        finally:
            Path(name).unlink(missing_ok=True)
