# Run the French study on CodSpeed

In GitHub Actions, dispatch **CodSpeed French study pilot** on the branch you
want to measure. Choose `fresh` for Guéret's simulation time or `cold` to include
input preparation. The job runs on demand and uses the same study as the
[local benchmark](../README.md).

Compare the branch with `main` using the same cache mode in CodSpeed. The job
artifacts contain the run times, traces and numeric tables for each round.
Use a separate timing baseline for local Pixi runs.

The first hosted run needs [macro runner access for the public repository](https://codspeed.io/docs/integrations/ci/github-actions/macro-runners#repository-access).
