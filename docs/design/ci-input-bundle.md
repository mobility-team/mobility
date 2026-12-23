# CI input bundle

The CI input bundle provides Geofabrik region boundaries, the Limousin
OpenStreetMap extract dated 2026-01-01, ADMIN EXPRESS boundaries and a Limoges
GTFS archive. Some tests also download other sources.

CI verifies the published checksum before restoring the bundle into Mobility's
data folder. The current [v7 release](https://github.com/mobility-team/mobility/releases/tag/ci-inputs-v7)
repackages the same source files as v6 with the current cache identities.

## When to make a new bundle

Make a new bundle when Mobility changes the region data it needs, the default
extract date, or the way it identifies cached data. Also make one when the
source data needs updating or you want to add another CI input. A compatibility
error during restore means the bundle needs checking. A temporary network
outage alone does not require a new bundle.

There is no automatic refresh. The boundaries are downloaded when you create
the bundle; the extract date comes from Mobility's code.

## How to make and publish a bundle

A maintainer with release permissions can follow these steps from the Mobility
revision being tested. You need Pixi and a connection to Geofabrik. The example
uses `v8`; choose a new version each time.

1. Create the bundle, restore it to a test folder, and calculate its checksum:

   ```sh
   pixi run python .github/scripts/ci_input_bundle.py create mobility-ci-inputs-v8.zip \
     --osm-extract /path/to/limousin-260101.osm.pbf \
     --admin-express /path/to/admin-express.7z \
     --limoges-gtfs /path/to/limoges.zip
   pixi run python .github/scripts/ci_input_bundle.py restore mobility-ci-inputs-v8.zip /tmp/mobility-ci-v8-check
   pixi run python -c "import hashlib; from pathlib import Path; print(hashlib.sha256(Path('mobility-ci-inputs-v8.zip').read_bytes()).hexdigest())"
   ```

   Download the dated Limousin extract and compare its checksum with Geofabrik's
   published checksum before building: add `.md5` to the extract URL to find
   it. The script downloads the boundaries, includes the extract, checks the
   23 regions and records file checksums in the zip. Review the restored files and
   the manifest.

2. Publish the zip as a new GitHub prerelease. Record the tested Mobility
   commit, generation date, extract date and data source in the release notes.
   Only include data that can be redistributed. For example, replacing the
   placeholders with the tested commit and date:

   ```sh
   gh release create ci-inputs-v8 mobility-ci-inputs-v8.zip --target COMMIT --prerelease --title "CI inputs v8" --notes "Generated YYYY-MM-DD with Mobility COMMIT; extract date 2026-01-01. Source: Geofabrik / OpenStreetMap contributors. Includes the Limousin extract."
   ```

3. Update the bundle URL, filename and checksum in both
   `.github/workflows/test-suite.yml` and
   `.github/workflows/build-runtime-image.yml`. Update the version and date in
   this guide, run the bundle unit tests, and check both CI jobs.

Keep old releases: previous CI runs refer to them. If Geofabrik is unavailable,
you can create a bundle from a trusted existing Mobility data folder by adding
`--source-cache /path/to/mobility/data` to the create command. State in the
release notes that its original download date is unknown.
