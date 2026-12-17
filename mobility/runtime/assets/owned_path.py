"""A returned temporary file that owns its storage."""

from pathlib import Path


class OwnedPath(type(Path())):
    """A path whose files remain available until it is closed or discarded."""

    def with_segments(self, *segments):
        path = super().with_segments(*segments)
        path._directory_owner = getattr(self, "_directory_owner", None)
        return path

    def close(self):
        owner = getattr(self, "_directory_owner", None)
        if owner is not None:
            owner.cleanup()
            self._directory_owner = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
