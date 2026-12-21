from importlib import import_module
from zipfile import ZipFile

import pytest

from mobility.population.census_localized_individuals import CensusLocalizedIndividuals
from mobility.spatial.osm.geofabrik_regions import GeofabrikRegions
from mobility.surveys.france import EMPMobilitySurvey, ENTDMobilitySurvey


@pytest.mark.parametrize(
    ("region", "zone"),
    [("11", "A"), ("24", "B"), ("44", "C"), ("75", "D"), ("84", "E")],
)
def test_census_regions_select_their_source_archive(tmp_path, monkeypatch, region, zone):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    census = CensusLocalizedIndividuals(region)
    archive = census.inputs["archive"]

    assert census.inputs["zone"] == zone
    assert archive.inputs["filename"] == f"RP2019_INDCVIZ{zone}_csv.zip"
    assert archive.inputs["url"].startswith("https://www.data.gouv.fr/")


def test_census_regions_in_same_zone_share_the_archive(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    first = CensusLocalizedIndividuals("24")
    second = CensusLocalizedIndividuals("27")
    other = CensusLocalizedIndividuals("44")

    assert first.inputs["archive"].cache_path == second.inputs["archive"].cache_path
    assert first.inputs_hash != second.inputs_hash
    assert first.inputs["archive"].cache_path.parent != other.inputs["archive"].cache_path.parent


@pytest.mark.parametrize(
    ("survey_class", "module_name", "filename"),
    [(EMPMobilitySurvey, "emp", "emp-2019.zip"), (ENTDMobilitySurvey, "entd", "entd-2008.zip")],
)
def test_survey_source_change_isolates_download_and_extracted_files(
    tmp_path, monkeypatch, survey_class, module_name, filename
):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    module = import_module(f"mobility.surveys.france.{module_name}")
    downloads = []

    def download(url, path):
        downloads.append((url, path))
        path.parent.mkdir(parents=True, exist_ok=True)
        with ZipFile(path, "w") as archive:
            archive.writestr("data.txt", url)

    monkeypatch.setattr(module, "download_file", download)
    monkeypatch.setattr(survey_class, "parse_survey_data", lambda self, path: None)
    monkeypatch.setattr(survey_class, "get_cached_asset", lambda self: self.cache_path)
    monkeypatch.setattr(survey_class, "get_additional_inputs", lambda self: {"url": "https://example.test/first"})
    first = survey_class()
    monkeypatch.setattr(survey_class, "get_additional_inputs", lambda self: {"url": "https://example.test/second"})
    second = survey_class()

    first.create_and_get_asset()
    second.create_and_get_asset()

    assert first.inputs_hash != second.inputs_hash
    assert [url for url, _ in downloads] == ["https://example.test/first", "https://example.test/second"]
    assert all(path.name == filename for _, path in downloads)
    assert downloads[0][1].parent != downloads[1][1].parent
    for url, path in downloads:
        assert (path.parent / "data.txt").read_text() == url


def test_geofabrik_boundary_paths_and_date_affect_cache_identity(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    first = GeofabrikRegions("260101")
    later = GeofabrikRegions("270101")
    monkeypatch.setattr(GeofabrikRegions, "REGION_PATHS", ("/europe/france/alsace",))
    fewer = GeofabrikRegions("260101")

    assert first.inputs_hash != later.inputs_hash
    assert first.inputs_hash != fewer.inputs_hash
    assert fewer.inputs["boundary_urls"] == [
        "https://download.geofabrik.de/europe/france/alsace/alsace.poly"
    ]
