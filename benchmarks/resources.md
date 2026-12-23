# Measure benchmark resources

Use `ResourceMonitor(container)` after starting a Linux Docker container. Call `start()` before recording the benchmark start time. Call `stop(output, start, end, simulation)` after recording its end time. Both calls take a boundary sample.

`output` is the host run directory. `start`, `end` and each simulation interval use Unix seconds from `time.time()`. The return value contains `total`, `simulation` and `measurement`. Raw samples are saved in `resources.parquet`.

CPU and throttled time are in seconds. Memory and writable-layer sizes are in bytes, and their integrals are in byte-seconds. CPU averages and peaks are in cores. Block and network counters are in bytes. Values are interpolated at interval boundaries and integrated using the elapsed monotonic time between samples. Overlapping simulation intervals are merged. Peaks are sampled estimates.

The writable layer excludes mounted volumes. Network counters cover the container network namespace, excluding loopback. Block I/O comes from cgroup v2 and may be absent depending on the storage driver.

The monitor samples approximately once per second, plus command execution time. Only intervals bracketed by successful samples contribute. A short run may have no measurable interval. Missing counters are returned as `None`. Inspect `measurement` and the raw samples for coverage and errors. Container exit, missing Docker access, missing cgroup v2 files and unavailable tools can leave partial results. If the container exits before the last sample, the end of the run may be uncovered.

The wall clock maps requested windows to samples. A system clock adjustment can distort that mapping, although elapsed resource integration uses the monotonic clock. CPU peaks are averages over individual sample intervals, not instantaneous peaks. Disk size inspection may add overhead on large writable layers.

Disk results are changes from the initial writable-layer size, which is recorded as `disk_baseline_bytes`. If the initial size is unavailable, disk results are unavailable. A negative value means that the layer shrank. Disk size is inspected at the boundaries and about every 10 seconds between them. Intermediate values are interpolated. The other counters are sampled about every second. `measurement` gives the intended sampling intervals and the covered seconds for each counter and window. Missing samples and counter resets leave gaps in coverage. Disk coverage can include interpolated periods between successful size inspections.

`memory_kernel_peak_bytes` in `measurement` is the kernel's cgroup `memory.peak`, when available. It covers the container cgroup lifetime and may include time outside the requested windows. The per-window memory peaks are sampled estimates.
