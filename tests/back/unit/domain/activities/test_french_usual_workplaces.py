import pandas as pd
import pytest

from mobility.activities.work.usual_workplaces import FrenchUsualWorkplaces, prepare_workplace_reference


def test_reference_keeps_residents_and_reconciles_destination_codes():
    records = pd.DataFrame({
        "COMMUNE": ["87085", "87085", "87085", "87085", "87085", "75056", "99998"],
        "DCFLT": ["99999", "99999", "99999", "99140", "99123", "99999", "99999"],
        "DCLT": ["87085", "75101", "87085", "00000", "00000", "69381", "87085"],
        "IPONDI": [60.0, 25.0, 3.0, 10.0, 5.0, 7.0, 100.0],
    })
    mapping = pd.DataFrame({"insee_id": ["99140"], "bfs_id": ["6621"]})
    result = prepare_workplace_reference(records, mapping, ["fr-87085", "fr-75056"])
    pairs = result["pairs"].set_index(["home", "workplace"])["reference_people"]
    assert pairs["fr-87085", "fr-87085"] == 63
    assert pairs["fr-87085", "fr-75056"] == 25
    assert pairs["fr-87085", "ch-6621"] == 10
    assert pairs["fr-75056", "fr-69123"] == 7
    coverage = result["coverage"].set_index("home")
    assert coverage.loc["fr-87085", "reference_people"] == 103
    assert coverage.loc["fr-87085", "unresolved_people"] == 5
    assert result["unresolved"].iloc[0]["source_foreign_code"] == "99123"


def test_arrondissement_cannot_be_requested_as_complete_commune(monkeypatch, tmp_path):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    with pytest.raises(ValueError, match="complete"):
        FrenchUsualWorkplaces(["fr-75101"])


def test_reference_batch_without_simulation(monkeypatch, tmp_path):
    import zipfile
    import mobility
    from mobility.activities.work import usual_workplaces

    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))

    def fake_download(url, path):
        if str(path).endswith(".zip"):
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("FD_MOBPRO_2019.csv", "COMMUNE;DCFLT;DCLT;IPONDI\n87085;99999;87085;2.5\n")
        else:
            pd.DataFrame({"insee_id": ["99140"], "bfs_id": ["6621"]}).to_excel(path, index=False)

    monkeypatch.setattr(usual_workplaces, "download_file", fake_download)
    result = mobility.batch(reference=mobility.outputs.asset(FrenchUsualWorkplaces(["fr-87085", "fr-12345"]))).compute()["reference"]
    assert result["pairs"].iloc[0]["reference_people"] == 2.5
    coverage = result["coverage"].set_index("home")
    assert pd.isna(coverage.loc["fr-12345", "reference_people"])
    assert coverage.loc["fr-87085", "unresolved_people"] == 0
