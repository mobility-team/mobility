"""Prepare inputs or compute one study in a new Python process."""

import argparse
import json
import os
from pathlib import Path
import sys

import mobility

from benchmarks.cases import CASES
from benchmarks.report import write_tables


def _require_local_inputs(event, arguments):
    # A missing source must stop the Python worker instead of starting a download.
    if event == "socket.connect":
        address = arguments[1]
        if isinstance(address, tuple) and address[0] not in ("127.0.0.1", "::1"):
            raise RuntimeError(f"Network connection to {address[0]} requires a pinned local benchmark input.")
    elif event == "socket.getaddrinfo" and arguments[0] not in (None, "localhost", "127.0.0.1", "::1"):
        raise RuntimeError(f"Network lookup for {arguments[0]} requires a pinned local benchmark input.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=CASES)
    parser.add_argument("inputs", type=Path)
    parser.add_argument("phase", choices=("prepare", "compute"))
    parser.add_argument("output", type=Path)
    arguments = parser.parse_args()

    sys.addaudithook(_require_local_inputs)
    mobility.set_params(
        package_data_folder_path=os.environ["MOBILITY_PACKAGE_DATA_FOLDER"],
        project_data_folder_path=os.environ["MOBILITY_PROJECT_DATA_FOLDER"],
        r_packages=False,
        track_project_cache=False,
        logging_level="WARNING",
    )
    case = CASES[arguments.case]
    if arguments.phase == "prepare":
        case.prepare_inputs(arguments.inputs)
        return

    batch, metadata = case.build_case(arguments.inputs)
    arguments.output.mkdir(parents=True, exist_ok=True)
    write_tables(arguments.output, batch.compute())
    (arguments.output / "case.json").write_text(
        json.dumps(metadata, indent=2) + "\n", encoding="utf-8",
    )


if __name__ == "__main__":
    main()
