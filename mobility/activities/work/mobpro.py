"""Read the shared French 2019 census workplace source."""

import zipfile

import pandas as pd

from mobility.runtime.assets.downloaded_file import DownloadedFile


def mobpro_2019_sources(folder):
    return {
        "mobpro": DownloadedFile(
            "https://www.data.gouv.fr/fr/datasets/r/f3f22487-22d0-45f4-b250-af36fc56ccd0",
            folder / "rp2019-mobpro-csv.zip",
        ),
        "workplace_mapping": DownloadedFile(
            "https://www.data.gouv.fr/fr/datasets/r/a3643a84-3190-44ad-b933-84fb25459dce",
            folder / "insee_bfs_mapping.xlsx",
        ),
    }


def load_mobpro_2019(archive_path, mapping_path, columns, *, home_commune_codes=None):
    """Read selected MOBPRO fields and the French-to-Swiss workplace mapping."""
    dtypes = {column: float if column == "IPONDI" else str for column in columns}
    with zipfile.ZipFile(archive_path) as archive:
        member = next(
            (name for name in archive.namelist() if name.upper().endswith("FD_MOBPRO_2019.CSV")),
            None,
        )
        if member is None:
            raise ValueError(f"{archive_path} does not contain FD_MOBPRO_2019.csv.")
        with archive.open(member) as stream:
            if home_commune_codes is None:
                records = pd.read_csv(stream, sep=";", usecols=columns, dtype=dtypes)
            else:
                chunks = pd.read_csv(
                    stream, sep=";", usecols=columns, dtype=dtypes, chunksize=500_000,
                )
                records = pd.concat(
                    [chunk[chunk["COMMUNE"].isin(home_commune_codes)] for chunk in chunks],
                    ignore_index=True,
                )
    return records, pd.read_excel(mapping_path, dtype=str)
