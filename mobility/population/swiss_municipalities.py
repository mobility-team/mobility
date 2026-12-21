"""Swiss municipality population and employment source."""

from mobility.runtime.assets.downloaded_file import DownloadedFile


def swiss_municipalities_workbook(folder):
    return DownloadedFile(
        "https://www.data.gouv.fr/fr/datasets/r/5529f7f8-7a00-4890-b453-0d215c7a5726",
        folder / "je-f-21.03.01.xlsx",
    )
