import pandas as pd

import mobility
from mobility.activities.shopping.countries.france import FrenchShoppingOpportunities
from mobility.activities.studies.countries.switzerland import SwissStudyOpportunities
from mobility.runtime.assets import downloaded_file
from mobility.runtime.assets.in_memory_asset import InMemoryAsset


class StudentTotals(InMemoryAsset):
    def __init__(self, schools):
        self.schools = schools
        super().__init__({"sources": schools.inputs["student_sources"]})

    def create_and_get_asset(self):
        return self.schools.get_swiss_student_totals()


class FrenchShops(InMemoryAsset):
    def __init__(self, shops):
        self.shops = shops
        super().__init__({"sources": shops.sources})

    def create_and_get_asset(self):
        return self.shops.filter_by_local_admin_unit_id(["fr-87085"])


def test_swiss_student_totals_read_each_registered_source_and_reuse_downloads(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    schools = SwissStudyOpportunities(["ch-1"])
    sources = schools.inputs["student_sources"]
    values = {"oblig": 10, "heu": 20, "hes": 30, "hep": 40}
    downloads = []

    def download(url, path):
        key = next(key for key, source in sources.items() if source.inputs["url"] == url)
        downloads.append(key)
        pd.DataFrame({"Année": ["2023/24", "2024/25", "2022/23"],
                      "VALUE": [values[key], values[key], 999]}).to_csv(path, index=False)
        return path

    monkeypatch.setattr(downloaded_file, "download_file", download)
    for _ in range(2):
        result = mobility.batch(totals=mobility.outputs.asset(StudentTotals(schools))).compute()["totals"]
        assert result == {"oblig": 10.0, "superieur": 90.0}
    assert sorted(downloads) == sorted(values)
    assert len({source.cache_path.parent for source in sources.values()}) == 4


def test_french_shops_read_registered_establishments_and_filter_units(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    shops = FrenchShoppingOpportunities()
    assert shops.sources == [shops.establishments, shops.turnover.source]
    downloads = []

    def download(url, path):
        downloads.append(url)
        pd.DataFrame({"DEPCOM": ["87085", "75056", "87085"], "TYPEQU": ["B101", "B101", "A101"],
                      "LONGITUDE": [1.2, 2.3, 1.2], "LATITUDE": [45.8, 48.8, 45.8]}).to_parquet(path)
        return path

    monkeypatch.setattr(downloaded_file, "download_file", download)
    monkeypatch.setattr(shops.turnover, "prepare_shops_turnover_ratio", lambda: pd.DataFrame({
        "code_equipement": ["B101"], "naf_id": ["471"], "turnover_by_equipment": [250.0],
    }))
    result = mobility.batch(shops=mobility.outputs.asset(FrenchShops(shops))).compute()["shops"]
    assert result.to_dict("records") == [
        {"local_admin_unit_id": "fr-87085", "naf_id": "471", "lon": 1.2, "lat": 45.8, "turnover": 250.0}
    ]
    assert downloads == [shops.establishments.inputs["url"]]
    assert shops.establishments.cache_path.exists()
