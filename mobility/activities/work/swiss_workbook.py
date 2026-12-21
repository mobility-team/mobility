"""Read the published Swiss workplace workbook shared by workplace inputs."""

import pandas as pd
from mobility.runtime.assets.downloaded_file import DownloadedFile


def swiss_workplace_workbook(folder):
    return DownloadedFile(
        "https://www.data.gouv.fr/fr/datasets/r/9376a647-69d5-4f3d-b2ac-e9421425608d",
        folder / "je-f-11.04.04.05.xlsx",
    )


def load_swiss_workplace_workbook(path):
    """Return the published municipality rows for 2014, 2018 and 2020."""
    return pd.read_excel(path, skiprows=4, nrows=95406)
