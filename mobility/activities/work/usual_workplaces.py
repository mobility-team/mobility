"""Reference counts of French residents by usual workplace, from MOBPRO 2019."""

import os
import pathlib
import re
import zipfile

import pandas as pd

from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.io.download_file import download_file


# Mobility represents these cities by arrondissement. MOBPRO's COMMUNE field
# already identifies the complete city, which is the common reporting boundary.
ARRONDISSEMENTS = {
    **{f"{code:05d}": "75056" for code in range(75101, 75121)},
    **{f"{code:05d}": "69123" for code in range(69381, 69390)},
    **{f"{code:05d}": "13055" for code in range(13201, 13217)},
}


def prepare_workplace_reference(records, swiss_mapping, home_communes):
    """Aggregate source records and retain unresolved source codes for audit."""
    records = records.copy()
    records["home"] = "fr-" + records["COMMUNE"].astype("string")
    records = records[records["home"].isin(home_communes)].copy()
    foreign = records["DCFLT"].astype("string").str.replace(".", "", regex=False)
    domestic = foreign.eq("99999").fillna(False)
    workplace = records["DCLT"].astype("string")
    workplace = workplace.replace(ARRONDISSEMENTS)
    # Exclude placeholders rather than treating them as commune identifiers.
    valid_domestic = domestic & workplace.str.fullmatch(r"(?:\d{5}|2[AB]\d{3})", na=False)
    valid_domestic &= ~workplace.isin(["00000", "99999", "ZZZZZ"])
    mapping = swiss_mapping.dropna(subset=["insee_id", "bfs_id"]).drop_duplicates("insee_id")
    swiss = foreign.map(mapping.set_index("insee_id")["bfs_id"])
    records["workplace"] = pd.Series(pd.NA, index=records.index, dtype="string")
    records.loc[valid_domestic, "workplace"] = "fr-" + workplace[valid_domestic]
    valid_swiss = ~domestic & swiss.notna()
    records.loc[valid_swiss, "workplace"] = "ch-" + swiss[valid_swiss].astype("string")
    records["source_foreign_code"] = foreign.fillna("<missing>")
    records["source_workplace_code"] = workplace.fillna("<missing>")
    records = records.rename(columns={"IPONDI": "reference_people"})
    known = records[records["workplace"].notna()]
    unresolved = records[records["workplace"].isna()]
    pairs = known.groupby(["home", "workplace"], as_index=False)["reference_people"].sum()
    audit = unresolved.groupby(["home", "source_foreign_code", "source_workplace_code"], as_index=False)["reference_people"].sum()
    totals = records.groupby("home")["reference_people"].sum()
    resolved = known.groupby("home")["reference_people"].sum()
    coverage = pd.DataFrame({"home": list(home_communes)}).set_index("home")
    coverage["reference_people"] = totals
    coverage["known_people"] = resolved
    coverage.loc[coverage["reference_people"].notna(), "known_people"] = coverage.loc[coverage["reference_people"].notna(), "known_people"].fillna(0.0)
    coverage["unresolved_people"] = coverage["reference_people"] - coverage["known_people"]
    return {"pairs": pairs, "coverage": coverage.reset_index(), "unresolved": audit}


class FrenchUsualWorkplaces(FileAsset):
    """MOBPRO 2019 counts for complete French home communes, without a trip run.

    Pass full 2019 commune identifiers such as ``fr-87085``. Paris, Lyon and
    Marseille must be requested as whole communes, not individual arrondissements.
    Results contain ``pairs``, ``coverage`` and ``unresolved`` DataFrames.
    """

    def __init__(self, home_communes):
        communes = tuple(sorted(set(home_communes)))
        if not communes or any(not isinstance(code, str) or not re.fullmatch(r"fr-(?:\d{5}|2[AB]\d{3})", code) or code[3:] in ARRONDISSEMENTS for code in communes):
            raise ValueError("Select complete French communes using 2019 IDs, for example fr-87085; arrondissement IDs are not complete communes.")
        folder = pathlib.Path(os.environ["MOBILITY_PACKAGE_DATA_FOLDER"]) / "insee"
        super().__init__({"home_communes": communes, "version": 1}, {
            name: folder / f"usual_workplaces_2019_{name}.parquet"
            for name in ("pairs", "coverage", "unresolved")
        })

    def get_cached_asset(self):
        result = {name: pd.read_parquet(path) for name, path in self.cache_path.items()}
        result["metadata"] = self.metadata()
        return result

    @staticmethod
    def metadata():
        return {"source": "INSEE MOBPRO", "year": 2019, "role": "reference", "unit": "weighted people"}

    def create_and_get_asset(self):
        folder = pathlib.Path(os.environ["MOBILITY_PACKAGE_DATA_FOLDER"]) / "insee"
        archive = folder / "rp2019-mobpro-reference.zip"
        mapping_path = folder / "insee_bfs_mapping.xlsx"
        download_file("https://www.data.gouv.fr/fr/datasets/r/f3f22487-22d0-45f4-b250-af36fc56ccd0", archive)
        download_file("https://www.data.gouv.fr/fr/datasets/r/a3643a84-3190-44ad-b933-84fb25459dce", mapping_path)
        mapping = pd.read_excel(mapping_path, dtype=str)
        with zipfile.ZipFile(archive) as source:
            name = next(name for name in source.namelist() if name.upper().endswith("FD_MOBPRO_2019.CSV"))
            with source.open(name) as stream:
                chunks = pd.read_csv(
                    stream, sep=";", usecols=["COMMUNE", "DCFLT", "DCLT", "IPONDI"],
                    dtype={"COMMUNE": str, "DCFLT": str, "DCLT": str, "IPONDI": float},
                    chunksize=500_000,
                )
                selected_codes = {code[3:] for code in self.home_communes}
                records = pd.concat(
                    [chunk[chunk["COMMUNE"].isin(selected_codes)] for chunk in chunks],
                    ignore_index=True,
                )
        result = prepare_workplace_reference(records, mapping, self.home_communes)
        for name, frame in result.items():
            frame.to_parquet(self.cache_path[name], index=False)
        result["metadata"] = self.metadata()
        return result
