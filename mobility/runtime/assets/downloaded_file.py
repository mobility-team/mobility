"""Source files downloaded through the normal asset cache."""

from pathlib import Path

from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.input_hashing import hash_inputs
from mobility.runtime.io.download_file import clean_path, download_file


class DownloadedFile(FileAsset):
    """Keep downloads and their unpacked files separate by source identity."""

    def __init__(self, url: str, path: Path):
        path = clean_path(path)
        inputs = {"url": url, "filename": path.name}
        # Isolate the directory too, since different archives can contain
        # members with identical names.
        super().__init__(inputs, path.parent / hash_inputs(inputs) / path.name)

    def get_cached_asset(self) -> Path:
        return self.cache_path

    def create_and_get_asset(self) -> Path:
        return download_file(self.inputs["url"], self.cache_path)
