# Prepare the benchmark inputs

Run the download command once for your case and give it a new folder outside the checkout.

```sh
pixi run python -m benchmarks.fetch_inputs --case gueret --output ../benchmark-inputs/gueret
```

The command downloads the sources, extracts the required files from the ZIP archives and checks every file against the pinned SHA-256 checksum. It writes the bundle only after all checks pass. Use the same bundle for both revisions and all cache modes.

If your network relies on certificates installed in the operating system, add `--use-truststore`.

## Assemble a bundle from existing source files

Use the same pinned source files for both Mobility revisions. Create a bundle folder outside the checkout and copy [input-manifest.json](input-manifest.json) to `manifest.json` in that folder. Each case lists the files it needs, their source and their SHA-256 checksum. Save the files at the relative paths in the manifest, including the first `package` or `inputs` folder. Filenames can differ from the publisher's names.

For files with a download URL, save the bytes from that URL at the listed path. The Guéret workplace comparison also needs the MOBPRO archive and the French–Swiss commune mapping. Both cases use the Swiss boundaries and commune categories to check which countries intersect the study area.

## Use the CI archive for Geofabrik files

Download `mobility-ci-geofabrik-v4.zip` from the [Mobility CI input release](https://github.com/mobility-team/mobility/releases/tag/ci-inputs-geofabrik-v4). Extract `f672ec0c2a8cf1ad2a65cfb35476483b-geofabrik_regions.gpkg` into `package/`. Recreating this GeoPackage can change its checksum, so use the released file.

For Guéret, extract the `osm/1215f7f3316d80f68e85c75fa94f7ef0-limousin-260101.osm.pbf` file from the same ZIP into `package/osm/`. For Troyes, download the dated Champagne-Ardenne PBF at the URL in the manifest. The CI release has only the Limousin extract.

Extract the `.inputs-hash` files for the region GeoPackage and the Limousin PBF from the CI ZIP alongside their data files. For Champagne-Ardenne, write the 32 ASCII characters at the start of the PBF filename to the `.inputs-hash` file in the manifest. Omit the newline.

## Extract the survey files

Download `emp-2019.zip` once into `package/mobility_surveys/EMP-2019/`. Extract the seven named CSV files from the archive into that same folder and keep the original filenames. Mobility reads those CSVs directly when the archive is already present.

## Run with the pinned files

Set `MOBILITY_BENCHMARK_INPUTS` to the absolute path of the bundle folder. Then run one case from a Mobility checkout.

```sh
pixi run python -m benchmarks.run_case --case gueret --cache cold --output run-results/gueret-cold
```

The runner checks the SHA-256 values before timing and copies the files into private folders. If a file is missing or its checksum differs, check the source, saved filename and archive member before running again. Use a new output directory for each run.
