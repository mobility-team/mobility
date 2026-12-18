# Run the Guéret benchmark on CodSpeed

The CodSpeed job measures the same study worker as the local command. It fetches
the pinned sources before benchmarking, then stages a separate run directory
before each calibration, warmup and timed round. The report and trace checks
run after each measurement.

The study job uses `codspeed-french-studies.yml` and explicitly runs
`study_bench.py`. The kernel benchmarks in PR #478 use normal pytest discovery
under `benchmarks/`. [PR #478](https://github.com/mobility-team/mobility/pull/478)

## Start a pilot run

Use the **CodSpeed French study pilot** workflow in GitHub Actions. Choose
`fresh` to prepare reusable inputs before timing. Choose `cold` to start the
timer with the pinned source files available. The job runs manually and has no
performance threshold.

The CodSpeed macro runner needs available usage credits and access to the
repository. For a public repository, the GitHub organization must allow public
repositories in its default runner group. See the [CodSpeed macro runner guide](https://codspeed.io/docs/integrations/ci/github-actions/macro-runners#repository-access).
Hosted validation is pending macro runner access for this public repository.

## Check the first measurements

Run the fresh study twice on the same commit and download the run artifacts.
Check that preparation advances zero simulation steps and each measured run
advances the configured number. Compare the numeric tables across rounds and
the CodSpeed walltime with the worker times in `run.json`. Check the cold mode
after the fresh measurements agree.

The pilot uses Mobility's Ubuntu 24.04 CI image with Python 3.12 and R 4.4.1.
Treat its timing as a separate baseline from local Pixi runs. The hosted
workflow and upload have yet to be verified on a CodSpeed macro runner with
this job container.
