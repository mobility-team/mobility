# Benchmark French weekday travel

Use these studies to check runtime and model outputs after changing Mobility. Run the same study with the same number of steps in both revisions. To examine the effect of more simulation steps, keep the revision fixed.

## Compare revisions

Use the [Docker sweep](docker.md) for developer comparisons. Each study starts with the CI image and a verified copy of the versioned CI input bundle. The project cache is empty. Mobility downloads any missing sources normally.

## Run one study in an installed Pixi environment

```shell
pixi run python -m benchmarks.run_case --case gueret --steps 5 --output results/gueret-5
```

Choose an empty output directory. The study installs required R packages, downloads inputs through Mobility and starts with empty package and project data folders. The temporary folders are removed after the run. For Troyes, use `--case troyes --gtfs-file path/to/tcat.zip` with a TCAT timetable covering 1 December 2026.

## Read the results

The version 1 `run.json` records study settings, reference roles, observed sources, timings in seconds and run status. The `tables` directory holds Parquet outputs. A failed study keeps its completed trace spans when available. The Docker runner adds installation and resource measurements to the same record.

Guéret models weekdays with car, walking and cycling. It includes communes entirely within a 12 km radius of the centre. Level of detail 1 splits communes into smaller zones based on building density. The six activities are home, work, studies, shopping, leisure and other. Earlier runs with three activities and one zone per commune have a different workload. Keep them in separate directories. Mobility builds demand from weighted population groups. The individual sample size of 500 only describes a separate file produced during population preparation. It does not set the number of people represented in the simulation. Check `study.represented_people` and `study.population_groups_sha256` when comparing runs.

- The last step supplies trips, distance and time per resident, mode shares and immobility by socio-professional category. Agreement with EMP measures fit to a model input. The reference weights mobile diaries and uses a separate immobility estimate. Inspect survey coverage by home zone for fallback matches and uncovered residents.
- For Guéret residents, Mobility takes the longest work stop in each plan and scales the weighted destination distribution to the census employed-resident total. MOBPRO describes usual workplaces. The model also uses related census job counts. Check workplace coverage and unresolved destinations before interpreting gaps.
- The activity table compares trip shares by destination activity with EMP. MOBSCO describes usual study destinations for enrolled residents. The model uses residents with a study stop on the simulated day and draws on related study inputs. Check `education.coverage` for unresolved destinations and enrolments outside the area before interpreting `education.pairs`.

## Interpret the timings

The standalone timer starts before configuration and stops when the tables are written. It excludes the subsequent group fingerprint and report generation. The Docker timer starts at checkout and includes dependency synchronisation and input bundle restoration. It excludes preparing the CI image and exporting results.

Asset preparation covers study construction through the start of the first outer step, including initialisation. Simulation time sums the outer steps. These include checkpointing and any output calculations performed while a step is active. Output production covers the end of the last step through table writing. Table writing is also reported separately.

Download time sums observed calls to the standard file downloader, including retries. Parallel downloads can overlap each other and other phases. Checksums are calculated before adapters can delete their archives. Their time is included in the observed workflow. The phase times do not add up to the total.

Older revisions may lack download timing events. A missing measurement is stored as null. Source hashes cover files reported by the downloader and local timetable. They cannot establish that every external response matched. Check the observed sources and settings before attributing a difference to code.
