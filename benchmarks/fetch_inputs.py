"""Download and verify the pinned source files for a benchmark case."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile

from benchmarks.cache import INPUT_FOLDERS
from mobility.config import setup_ssl_truststore
from mobility.runtime.io.download_file import download_file


DEFAULT_MANIFEST = Path(__file__).with_name("input-manifest.json")


def fetch_inputs(manifest_path: Path, case_name: str, output: Path) -> None:
    """Publish a new bundle only after every requested source passes its checksum."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    entries = manifest.get("cases", {}).get(case_name)
    if manifest.get("format") != 1 or not entries:
        raise ValueError(f"No supported input manifest entries for {case_name!r} in {manifest_path}.")
    if output.exists():
        raise FileExistsError(f"A file or directory already exists at {output}. Choose a new bundle directory.")

    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="mobility-inputs-", dir=output.parent) as temp:
        temp_dir = Path(temp)
        bundle = temp_dir / "bundle"
        bundle.mkdir()
        downloads = {}
        seen = set()
        for entry in entries:
            path = entry["path"]
            parts = path.split("/")
            if (
                len(parts) < 2 or parts[0] not in INPUT_FOLDERS
                or any(part in {"", ".", ".."} or "\\" in part or ":" in part for part in parts)
                or path.casefold() in seen
            ):
                raise ValueError(f"Invalid or duplicate benchmark input path {path!r}.")
            seen.add(path.casefold())
            destination = bundle.joinpath(*parts)
            destination.parent.mkdir(parents=True, exist_ok=True)

            inline_text = entry.get("inline_text")
            member = entry.get("archive_member")
            if inline_text is not None:
                if not isinstance(inline_text, str) or member is not None:
                    raise ValueError(f"Invalid inline source definition for {path!r}.")
                destination.write_bytes(inline_text.encode("utf-8"))
            else:
                url = entry["source"]
                if not url.startswith("https://"):
                    raise ValueError(f"Missing HTTPS download URL or inline data for {path!r}.")
                if url not in downloads:
                    downloads[url] = download_file(url, temp_dir / f"download-{len(downloads)}")
                download = downloads[url]
                if member is None:
                    shutil.copyfile(download, destination)
                else:
                    with ZipFile(download) as archive, archive.open(member) as source, destination.open("wb") as file:
                        shutil.copyfileobj(source, file)

            with destination.open("rb") as file:
                checksum = hashlib.file_digest(file, "sha256").hexdigest()
            if checksum != entry["sha256"]:
                raise ValueError(f"SHA-256 mismatch for {path}: expected {entry['sha256']}, got {checksum}.")

        (bundle / "manifest.json").write_text(
            json.dumps({"format": 1, "cases": {case_name: entries}}, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        bundle.rename(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", required=True, help="Name in the pinned input manifest")
    parser.add_argument("--output", type=Path, required=True, help="New input bundle directory")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST, help="Pinned source manifest")
    parser.add_argument("--use-truststore", action="store_true", help="Use the machine's TLS certificate store")
    args = parser.parse_args()
    try:
        setup_ssl_truststore(inject_into_ssl=args.use_truststore)
        fetch_inputs(args.manifest, args.case, args.output)
    except (OSError, ValueError, KeyError, BadZipFile) as error:
        parser.exit(1, f"Could not prepare benchmark inputs: {error}\n")


if __name__ == "__main__":
    main()
