# Run the Guéret benchmark sweep

Run cold Guéret studies in Docker to compare elapsed time and resource use. Install Docker Desktop on Windows or Docker Engine on Linux, and start its Linux container service. Each repetition needs at least 16 GiB of available container memory and four CPUs, plus disk space for dependencies and downloaded study data.

```shell
pixi run python -m benchmarks.run --revision origin/main --case gueret --steps 2 5 10 --repetitions 1 --output benchmark-results
```

The revision must be available from the public Mobility GitHub repository. Omit `--revision` to use `origin/main`. An unpushed commit cannot be checked out inside the container. The local benchmark harness is copied separately, so its changes need not be committed or pushed. Each repetition starts a fresh Ubuntu container with four CPUs, 16 GiB of memory and no swap. It installs system tools, clones the revision, installs Pixi and dependencies, installs R packages, and runs the study. It does not mount host caches. Downloads and network availability affect the results.

If your network requires a corporate certificate authority, add `--ca-file path/to/ca.pem`. Supply one public PEM CA certificate, without a private key. The runner validates it, installs it in the container's system trust store, and records its SHA-256 digest in `run.json`. The host needs OpenSSL on its command path to check the CA constraint. Without this option, no certificate is copied from the host.

Each repetition directory contains `run.json`, `run.log`, resource samples and any exported tables. Total time starts with system setup and ends when the tables are written. Image pull, container startup and export are recorded separately. A failed repetition retains its log and status, and the remaining repetitions still run. Inspect failures before comparing runs. The scorecard summarizes the completed runs.

Read [study definitions](README.md), [resource measurements](resources.md) and [scorecard comparisons](scorecard.md) before interpreting differences. The runner makes one attempt per repetition. It records downloader retries separately when the target revision reports them. Use a new directory for each sweep.

The repository targets glibc 2.28. The two native Python packages publish Linux wheels for glibc 2.34. Within the disposable Ubuntu checkout, the runner declares a compatible Pixi platform and asks Pixi to update only those two packages. It checks for Linux wheels before installation and records the solver output and lock digest. The repository lock stays unchanged. This measures a wheel-based installation. The R installer uses the same Ubuntu package repository as CI. If it builds `fs` from source, it uses bundled libuv because the Pixi compiler cannot see Ubuntu’s system header.
