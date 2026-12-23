import enum
import json
import os
import pathlib

import pytest


# -------------------- Patch JSON global (dès l'import) --------------------
# Replace the default encoder to support "exotic" objects during json.dumps/json.dump
class _FallbackJSONEncoder(json.JSONEncoder):
    def default(self, o):
        if isinstance(o, enum.Enum):
            return getattr(o, "value", o.name)
        for attr in ("model_dump", "dict"):
            method = getattr(o, attr, None)
            if callable(method):
                try:
                    return method()
                except Exception:
                    pass
        if hasattr(o, "__dict__"):
            return o.__dict__
        return str(o)


# Important: replace _default_encoder so it applies even if other modules did `from json import dumps`.
json._default_encoder = _FallbackJSONEncoder()  # type: ignore[attr-defined]


# -------------------- Fixtures de test --------------------
def get_test_data():
    return {
        "transport_zones_local_admin_unit_id": "fr-87085",  # Limoges keeps tests inside the smaller Limousin OSM extract.
        "transport_zones_radius": 10.0,
        "population_sample_size": 10,
    }

@pytest.fixture(scope="module")
def test_data():
    return get_test_data()


@pytest.fixture
def limoges_gtfs_parameters():
    if os.environ.get("MOBILITY_TEST_LIVE_GTFS") == "1":
        folder = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"]) / "inputs" / "gtfs_sources"
        folder.mkdir(parents=True, exist_ok=True)
        return {
            "gtfs_reference_date": "2026-01-01",
            "gtfs_sources_folder": str(folder),
            # These resources have no archive before the reference date.
            "excluded_gtfs_sources": ["transport_data_gouv:83830", "transport_data_gouv:84253",
                                      "transport_data_gouv:84341"],
            "gtfs_feed_priority": [
                "transport_data_gouv:82321",
                "transport_data_gouv:82340",
                "transport_data_gouv:82348",
                "transport_data_gouv:83194",
                "transport_data_gouv:83582",
                "transport_data_gouv:83675",
            ],
        }

    feed = pathlib.Path(os.environ["MOBILITY_PACKAGE_DATA_FOLDER"]) / "gtfs" / "limoges-20261120.zip"
    if not feed.is_file():
        pytest.fail(f"Restore the CI input bundle to provide the Limoges GTFS archive at {feed}.")
    return {
        "gtfs_source": "files",
        "gtfs_files": [str(feed)],
        "gtfs_service_start_date": "2026-12-01",
        "gtfs_service_end_date": "2026-12-01",
    }
