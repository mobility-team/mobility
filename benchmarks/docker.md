# Run the Guéret benchmark sweep

Run Guéret studies with an empty project cache in Docker to compare elapsed time and resource use. Install Docker Desktop on Windows or Docker Engine on Linux, and start its Linux container service. Each repetition needs at least 16 GiB of available container memory and four CPUs, plus disk space for dependencies and downloaded study data.

```shell
pixi run python -m benchmarks.run --revision origin/main --case gueret --steps 2 5 10 --repetitions 1 --output benchmark-results
```

The revision must be available from the public Mobility GitHub repository. Omit `--revision` to use `origin/main`. An unpushed commit cannot be checked out inside the container. The local benchmark harness is copied separately, so its changes need not be committed or pushed. Each repetition starts a fresh container from the Mobility CI image used by the test workflow with four CPUs, 16 GiB of memory and no swap. It clones the revision, synchronizes Python and R dependencies as CI does, verifies and restores the versioned CI input bundle, and runs the study. It records the image digest and uses no host cache mounts. Downloads and network availability affect the results.

The [v7 input bundle](https://github.com/mobility-team/mobility/releases/tag/ci-inputs-v7) provides the Limousin road extract, region boundaries and the ADMIN EXPRESS archive. The runner verifies the SHA-256 checksum before restoring it. Other inputs, including EMP and INSEE files, still use normal downloads. Check their identities before comparing runs.

If your network requires a corporate certificate authority, add `--ca-file path/to/ca.pem`. Supply one public PEM CA certificate, without a private key. The runner validates it, installs it in the container's system trust store, and records its SHA-256 digest in `run.json`. The host needs OpenSSL on its command path to check the CA constraint. Without this option, no certificate is copied from the host.

Each repetition directory contains `run.json`, `run.log`, resource samples and any exported tables. Total time starts with checkout and ends when the tables are written. Image pull, container startup, optional certificate setup and export are recorded separately. The input bundle URL and checksum are recorded with the results. A failed repetition retains its log and status, and the remaining repetitions still run. Inspect failures before comparing runs. The scorecard summarizes the completed runs.

Read [study definitions](README.md), [resource measurements](resources.md) and [scorecard comparisons](scorecard.md) before interpreting differences. The runner makes one attempt per repetition. It records downloader retries separately when the target revision reports them. Use a new directory for each sweep.
