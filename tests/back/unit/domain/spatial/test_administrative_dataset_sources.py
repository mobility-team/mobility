from importlib import import_module
from io import BytesIO
from zipfile import ZipFile

from batch_test_support import resolve_for_test

from mobility.runtime.assets.file_asset import FileAsset
from mobility.spatial.admin_datasets import SwissTopoBoundariesDataset


class BoundaryReader(FileAsset):
    def __init__(self, dataset, path):
        super().__init__({"dataset": dataset}, path)

    def get_cached_asset(self):
        return self.cache_path.read_text(encoding="utf-8")

    def create_and_get_asset(self):
        self.cache_path.write_bytes(self.inputs["dataset"]._get().read_bytes())
        return self.get_cached_asset()


def test_boundary_url_versions_download_extraction_and_consumer(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    downloads = []
    first_url = "https://example.test/first/boundaries.zip"
    second_url = "https://example.test/second/boundaries.zip"

    def request(url, **kwargs):
        downloads.append(url)
        content = BytesIO()
        with ZipFile(content, "w") as archive:
            archive.writestr(SwissTopoBoundariesDataset.gpkg_name, url)

        class Response:
            status_code = 200
            headers = {}

            def iter_content(self, chunk_size):
                yield content.getvalue()

            def close(self):
                pass

        return Response()

    monkeypatch.setattr(import_module("mobility.runtime.io.download_file"), "request_url", request)

    def reader_for(url):
        monkeypatch.setattr(SwissTopoBoundariesDataset, "url", url)
        return BoundaryReader(SwissTopoBoundariesDataset(), tmp_path / "boundary.txt")

    first = reader_for(first_url)
    second = reader_for(second_url)
    first_dataset = first.inputs["dataset"]
    second_dataset = second.inputs["dataset"]
    assert first_dataset.archive_path.name == second_dataset.archive_path.name
    assert first_dataset.archive_path != second_dataset.archive_path
    assert first_dataset.gpkg_path != second_dataset.gpkg_path
    assert first.inputs_hash != second.inputs_hash
    assert resolve_for_test(first) == first_url
    assert resolve_for_test(second) == second_url
    assert resolve_for_test(reader_for(first_url)) == first_url
    assert downloads == [first_url, second_url]
