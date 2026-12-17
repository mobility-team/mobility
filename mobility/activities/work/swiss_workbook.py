"""Read the published Swiss workplace workbook shared by workplace inputs."""

import pandas as pd
from mobility.runtime.io.download_file import download_file


def load_swiss_workplace_workbook(data_folder):
    """Return the published municipality rows for 2014, 2018 and 2020."""
    path = data_folder / "je-f-11.04.04.05.xlsx"
    download_file("https://www.data.gouv.fr/fr/datasets/r/9376a647-69d5-4f3d-b2ac-e9421425608d", path)
    return pd.read_excel(path, skiprows=4, nrows=95406)
