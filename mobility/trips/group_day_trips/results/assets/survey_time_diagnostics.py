from __future__ import annotations

import numpy as np
import polars as pl

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.in_memory_asset import InMemoryAsset

from .person_metrics import RESULT_COLUMNS, SCOPE_COLUMNS
from .scoped_tables import release_scoped_run_tables


def _complete_replication_bins(values: pl.DataFrame, dimensions: list[str], columns: list[str]) -> pl.LazyFrame:
    """Include zero-valued bins for seeds where another seed has that bin."""
    data = values.lazy()
    scopes = data.select(SCOPE_COLUMNS + ["source"]).unique()
    bins = data.select(RESULT_COLUMNS + ["source"] + dimensions).unique()
    return (scopes.join(bins, on=RESULT_COLUMNS + ["source"], how="inner")
            .join(data, on=SCOPE_COLUMNS + ["source"] + dimensions, how="left")
            .with_columns(pl.col(columns).fill_null(0.0)))


class ActivityDurationDistribution(InMemoryAsset):
    """Compute model-vs-survey activity duration distributions."""

    def __init__(
        self,
        *,
        plan_steps: list[Asset],
        reference_plan_steps: Asset | None = None,
        scenarios: list[str],
        day_type: str,
        iterations: list[int],
        replications: list[int],
        bin_width_minutes: int,
        sensitivity_cases: list[str] | None = None,
    ) -> None:
        if bin_width_minutes <= 0:
            raise ValueError("bin_width_minutes must be positive.")

        self.plan_steps = list(plan_steps)
        self.reference_plan_steps = reference_plan_steps
        self.scenarios = list(scenarios)
        self.day_type = day_type
        self.iterations = list(iterations)
        self.replications = list(replications)
        self.sensitivity_cases = list(sensitivity_cases or ["base"])
        self.bin_width_minutes = bin_width_minutes

        super().__init__(
            {
                "version": 3,
                "plan_steps": tuple(self.plan_steps),
                "reference_plan_steps": reference_plan_steps,
                "scenarios": tuple(scenarios),
                "day_type": day_type,
                "iterations": tuple(iterations),
                "replications": tuple(replications),
                "sensitivity_cases": tuple(self.sensitivity_cases),
                "bin_width_minutes": bin_width_minutes,
            }
        )

    def create_and_get_asset(self) -> pl.DataFrame:
        """Build the distribution table for the requested result scope."""
        if len(self.plan_steps) != len(self.iterations):
            raise ValueError("Activity-duration metrics need one plan-step asset per iteration.")
        results = []
        for iteration, plan_steps_asset in zip(self.iterations, self.plan_steps):
            try:
                results.append(self.combine_replications(
                    self.iteration_by_replication(iteration, plan_steps_asset)
                ))
            finally:
                release_scoped_run_tables(iteration)
        return pl.concat(results, how="vertical_relaxed")

    def iteration_by_replication(self, iteration: int, plan_steps_asset: Asset) -> pl.DataFrame:
        """Reduce model and optional survey samples for one selected step."""
        duration_tables = [_activity_duration_samples(plan_steps_asset.get(), source="model")]
        if self.reference_plan_steps is not None:
            survey_steps = _with_result_scope(
                self.reference_plan_steps.get(), scenarios=self.scenarios,
                day_type=self.day_type, iterations=[iteration], replications=self.replications,
                sensitivity_cases=self.sensitivity_cases,
            )
            duration_tables.append(_activity_duration_samples(survey_steps, source="survey"))
        durations = pl.concat(duration_tables, how="vertical_relaxed")
        return self.distribution_by_replication(durations)

    def distribution_by_replication(self, durations: pl.DataFrame) -> pl.DataFrame:
        """Reduce duration samples to bins for each seed."""
        bin_width_hours = self.bin_width_minutes / 60.0
        distribution = (
            durations.lazy()
            .with_columns(
                duration_bin_start=(pl.col("duration") / bin_width_hours).floor() * bin_width_hours,
            )
            .with_columns(
                duration_bin_end=pl.col("duration_bin_start") + bin_width_hours,
                duration_bin_mid=pl.col("duration_bin_start") + bin_width_hours / 2.0,
                duration_label=pl.format(
                    "{}-{} h",
                    pl.col("duration_bin_start").round(2),
                    (pl.col("duration_bin_start") + bin_width_hours).round(2),
                ),
            )
            .group_by(
                SCOPE_COLUMNS
                + [
                    "source",
                    "activity",
                    "duration_bin_start",
                    "duration_bin_end",
                    "duration_bin_mid",
                    "duration_label",
                ]
            )
            .agg(
                weighted_visits=pl.col("weight").sum(),
                person_hours=(pl.col("duration") * pl.col("weight")).sum(),
            )
            .with_columns(
                probability=pl.col("weighted_visits")
                / pl.col("weighted_visits").sum().over(SCOPE_COLUMNS + ["source", "activity"])
            )
        )
        # The samples are already materialized. The streaming executor has
        # intermittently failed on this grouped string aggregation, so use
        # Polars' in-memory engine for this one reduction.
        return distribution.collect(engine="in-memory")

    @staticmethod
    def combine_replications(distribution: pl.DataFrame) -> pl.DataFrame:
        """Average the per-seed duration bins."""
        output_columns = RESULT_COLUMNS + [
            "source",
            "activity",
            "duration_bin_start",
            "duration_bin_end",
            "duration_bin_mid",
            "duration_label",
        ]
        return (
            _complete_replication_bins(
                distribution, [column for column in output_columns if column not in RESULT_COLUMNS + ["source"]],
                ["weighted_visits", "person_hours", "probability"],
            )
            .group_by(output_columns)
            .agg(
                pl.col("weighted_visits").mean().alias("weighted_visits"),
                pl.col("person_hours").mean().alias("person_hours"),
                pl.col("probability").mean().alias("probability"),
                pl.col("probability").std().alias("probability_std"),
                pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
            )
            .sort(output_columns)
            .collect(engine="streaming")
        )


class ActivityTimeSeries(InMemoryAsset):
    """Compute model-vs-survey activity occupancy over time."""

    def __init__(
        self,
        *,
        plan_steps: list[Asset],
        demand_groups: list[Asset],
        reference_plan_steps: Asset | None = None,
        scenarios: list[str],
        day_type: str,
        iterations: list[int],
        replications: list[int],
        interval_minutes: int,
        sensitivity_cases: list[str] | None = None,
    ) -> None:
        if interval_minutes <= 0 or 1440 % interval_minutes != 0:
            raise ValueError("interval_minutes must be a positive divisor of 1440.")

        self.plan_steps = list(plan_steps)
        self.demand_groups = list(demand_groups)
        self.reference_plan_steps = reference_plan_steps
        self.scenarios = list(scenarios)
        self.day_type = day_type
        self.iterations = list(iterations)
        self.replications = list(replications)
        self.sensitivity_cases = list(sensitivity_cases or ["base"])
        self.interval_minutes = interval_minutes

        super().__init__(
            {
                "version": 3,
                "plan_steps": tuple(self.plan_steps),
                "demand_groups": tuple(self.demand_groups),
                "reference_plan_steps": reference_plan_steps,
                "scenarios": tuple(scenarios),
                "day_type": day_type,
                "iterations": tuple(iterations),
                "replications": tuple(replications),
                "sensitivity_cases": tuple(self.sensitivity_cases),
                "interval_minutes": interval_minutes,
            }
        )

    def create_and_get_asset(self) -> pl.DataFrame:
        """Build the time series table for the requested result scope."""
        if len(self.plan_steps) != len(self.iterations):
            raise ValueError("Activity time-series metrics need one plan-step asset per iteration.")
        if len(self.demand_groups) != len(self.iterations):
            raise ValueError("Activity time-series metrics need one demand-group asset per iteration.")
        results = []
        for iteration, plan_steps_asset, demand_groups_asset in zip(
            self.iterations,
            self.plan_steps,
            self.demand_groups,
        ):
            try:
                results.append(
                    self._iteration_series(
                        iteration=iteration,
                        plan_steps_asset=plan_steps_asset,
                        demand_groups_asset=demand_groups_asset,
                    )
                )
            finally:
                release_scoped_run_tables(iteration)
        return pl.concat(results, how="vertical_relaxed")

    def _iteration_series(
        self,
        *,
        iteration: int,
        plan_steps_asset: Asset,
        demand_groups_asset: Asset,
    ) -> pl.DataFrame:
        """Aggregate one iteration before another run state is loaded."""
        return self.combine_replications(
            self.series_by_replication(
                iteration=iteration, plan_steps_asset=plan_steps_asset,
                demand_groups_asset=demand_groups_asset,
            )
        )

    def series_by_replication(
        self, *, iteration: int, plan_steps_asset: Asset, demand_groups_asset: Asset,
    ) -> pl.DataFrame:
        """Keep one activity time series per seed for the final reduction."""
        bins = _time_bins(interval_minutes=self.interval_minutes)
        total_population = (
            demand_groups_asset.get()
            .group_by(SCOPE_COLUMNS)
            .agg(total_population=pl.col("n_persons").cast(pl.Float64).sum())
        )
        model_series = _add_residual_home_time(
            _time_series_from_plan_steps(plan_steps_asset.get(), interval_minutes=self.interval_minutes),
            bins=bins,
            total_population=total_population,
        ).with_columns(source=pl.lit("model"))
        series_tables = [model_series]
        if self.reference_plan_steps is not None:
            survey_steps = _with_result_scope(
                self.reference_plan_steps.get(),
                scenarios=self.scenarios,
                day_type=self.day_type,
                iterations=[iteration],
                replications=self.replications,
                sensitivity_cases=self.sensitivity_cases,
            )
            survey_series = _add_residual_home_time(
                _time_series_from_plan_steps(survey_steps, interval_minutes=self.interval_minutes),
                bins=bins,
                total_population=total_population,
            ).with_columns(source=pl.lit("survey"))
            series_tables.append(survey_series)
        return pl.concat(series_tables, how="vertical_relaxed")

    @staticmethod
    def combine_replications(per_replication: pl.DataFrame) -> pl.DataFrame:
        """Average activity occupancy across seeds."""
        output_columns = RESULT_COLUMNS + ["source", "time_bin_start", "time_label", "label"]
        return (
            _complete_replication_bins(
                per_replication, ["time_bin_start", "time_label", "label"], ["n_persons"]
            )
            .group_by(output_columns)
            .agg(
                pl.col("n_persons").mean().alias("n_persons"),
                pl.col("n_persons").std().alias("n_persons_std"),
                pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
            )
            .sort(output_columns)
            .collect(engine="streaming")
        )


def _with_result_scope(
    plan_steps: pl.LazyFrame,
    *,
    scenarios: list[str],
    day_type: str,
    iterations: list[int],
    replications: list[int],
    sensitivity_cases: list[str],
) -> pl.LazyFrame:
    """Duplicate a reference table for each result scope."""
    scoped_tables = []
    for scenario in scenarios:
        for sensitivity_case in sensitivity_cases:
            for iteration in iterations:
                for replication in replications:
                    scoped_tables.append(
                        plan_steps.with_columns(
                            scenario=pl.lit(scenario, dtype=pl.String),
                            sensitivity_case=pl.lit(sensitivity_case, dtype=pl.String),
                            day_type=pl.lit(day_type, dtype=pl.String),
                            step=pl.lit(iteration, dtype=pl.Int32),
                            replication=pl.lit(replication, dtype=pl.Int64),
                        )
                    )
    return pl.concat(scoped_tables, how="vertical_relaxed")


def _activity_duration_samples(plan_steps: pl.LazyFrame, *, source: str) -> pl.DataFrame:
    """Extract weighted activity-duration samples from plan steps."""
    column_names = set(plan_steps.collect_schema().names())
    required_columns = set(SCOPE_COLUMNS + ["activity", "n_persons"])
    missing_columns = required_columns.difference(column_names)
    if missing_columns:
        raise ValueError(f"Plan steps are missing duration-distribution columns: {sorted(missing_columns)}.")

    if "duration_per_pers" in column_names:
        duration_expr = pl.col("duration_per_pers").cast(pl.Float64)
    elif {"duration", "n_persons"} <= column_names:
        duration_expr = pl.col("duration").cast(pl.Float64) / pl.col("n_persons").cast(pl.Float64)
    else:
        raise ValueError("Plan steps need either duration_per_pers or duration and n_persons.")

    samples = plan_steps.with_columns(
        source=pl.lit(source),
        activity=pl.col("activity").cast(pl.String),
        duration=duration_expr,
        weight=pl.col("n_persons").cast(pl.Float64),
    )
    samples = _filter_terminal_home_steps(samples, column_names)
    return (
        samples
        .filter(
            pl.col("duration").is_not_null()
            & pl.col("duration").is_finite()
            & (pl.col("duration") >= 0.0)
            & pl.col("weight").is_not_null()
            & pl.col("weight").is_finite()
            & (pl.col("weight") > 0.0)
        )
        .select(SCOPE_COLUMNS + ["source", "activity", "duration", "weight"])
        .collect(engine="streaming")
    )


def _filter_terminal_home_steps(plan_steps: pl.LazyFrame, column_names: set[str]) -> pl.LazyFrame:
    """Remove the final home stay and keep home stops reached during the day."""
    if "seq_step_index" in column_names:
        plan_key_candidates = [
            "country",
            "home_zone_id",
            "city_category",
            "csp",
            "n_cars",
            "activity_seq_id",
            "time_seq_id",
            "dest_seq_id",
            "mode_seq_id",
        ]
        plan_keys = [column for column in plan_key_candidates if column in column_names]
        if plan_keys:
            return (
                plan_steps
                .with_columns(is_terminal_step=pl.col("seq_step_index") == pl.col("seq_step_index").max().over(plan_keys))
                .filter(~((pl.col("activity") == "home") & pl.col("is_terminal_step")))
                .drop("is_terminal_step")
            )

    if "next_departure_time" in column_names:
        return plan_steps.filter(~((pl.col("activity") == "home") & (pl.col("next_departure_time") >= 24.0)))

    return plan_steps


def _time_series_from_plan_steps(
    plan_steps: pl.LazyFrame,
    *,
    interval_minutes: int,
) -> pl.DataFrame:
    """Aggregate explicit states stored in plan steps over time bins."""
    bins = _time_bins(interval_minutes=interval_minutes)
    bin_duration_hours = interval_minutes / 60.0
    n_bins = bins.height
    required_columns = set(
        SCOPE_COLUMNS
        + [
            "activity",
            "mode",
            "n_persons",
            "departure_time",
            "arrival_time",
            "next_departure_time",
        ]
    )
    missing_columns = required_columns.difference(plan_steps.collect_schema().names())
    if missing_columns:
        raise ValueError(f"Plan steps are missing activity-time-series columns: {sorted(missing_columns)}.")

    plan_steps = plan_steps.select(list(required_columns)).with_columns(
        activity=pl.col("activity").cast(pl.String),
        mode=pl.col("mode").cast(pl.String),
    )
    activity_intervals = plan_steps.select(
        SCOPE_COLUMNS
        + [
            pl.col("activity").alias("label"),
            pl.col("arrival_time").alias("interval_start"),
            pl.col("next_departure_time").alias("interval_end"),
            "n_persons",
        ]
    )
    transit_intervals = plan_steps.select(
        SCOPE_COLUMNS
        + [
            pl.format("in_transit:{}", pl.col("mode")).alias("label"),
            pl.col("departure_time").alias("interval_start"),
            pl.col("arrival_time").alias("interval_end"),
            "n_persons",
        ]
    )
    intervals = pl.concat([activity_intervals, transit_intervals], how="vertical_relaxed")
    return (
        intervals.lazy()
        .filter(pl.col("interval_end") > pl.col("interval_start"))
        .with_columns(
            start_bin_index=(
                (pl.col("interval_start") / pl.lit(bin_duration_hours))
                .floor()
                .clip(0, n_bins - 1)
                .cast(pl.UInt32)
            ),
            end_bin_index=(
                (pl.col("interval_end") / pl.lit(bin_duration_hours))
                .ceil()
                .clip(0, n_bins)
                .cast(pl.UInt32)
            ),
        )
        .with_columns(bin_index=pl.int_ranges("start_bin_index", "end_bin_index", step=1, dtype=pl.UInt32))
        .explode("bin_index")
        .join(bins.with_row_index("bin_index").lazy(), on="bin_index", how="inner")
        .with_columns(
            overlap_start=pl.max_horizontal("interval_start", "time_bin_start"),
            overlap_end=pl.min_horizontal("interval_end", "time_bin_end"),
        )
        .with_columns(
            overlap_hours=(pl.col("overlap_end") - pl.col("overlap_start")).clip(0.0, bin_duration_hours),
        )
        .filter(pl.col("overlap_hours") > 0.0)
        .with_columns(
            n_persons=(pl.col("n_persons") * pl.col("overlap_hours") / pl.lit(bin_duration_hours)),
        )
        .group_by(SCOPE_COLUMNS + ["time_bin_start", "time_label", "label"])
        .agg(n_persons=pl.col("n_persons").sum())
        .sort(SCOPE_COLUMNS + ["time_bin_start", "label"])
        .collect(engine="streaming")
    )


def _add_residual_home_time(
    time_series: pl.DataFrame,
    *,
    bins: pl.DataFrame,
    total_population: pl.LazyFrame,
) -> pl.DataFrame:
    """Fill missing occupancy in each bin as home time."""
    scope_bins = (
        total_population
        .select(SCOPE_COLUMNS + ["total_population"])
        .join(bins.lazy(), how="cross")
    )
    residual_home = (
        scope_bins
        .join(
            time_series.lazy()
            .group_by(SCOPE_COLUMNS + ["time_bin_start", "time_label"])
            .agg(stacked_total=pl.col("n_persons").sum()),
            on=SCOPE_COLUMNS + ["time_bin_start", "time_label"],
            how="left",
        )
        .with_columns(
            stacked_total=pl.col("stacked_total").fill_null(0.0),
            label=pl.lit("home"),
            n_persons=pl.col("total_population") - pl.col("stacked_total"),
        )
        .filter(pl.col("n_persons") != 0.0)
        .select(SCOPE_COLUMNS + ["time_bin_start", "time_label", "label", "n_persons"])
        .collect(engine="streaming")
    )
    return (
        pl.concat([time_series, residual_home], how="vertical_relaxed")
        .group_by(SCOPE_COLUMNS + ["time_bin_start", "time_label", "label"])
        .agg(n_persons=pl.col("n_persons").sum())
        .sort(SCOPE_COLUMNS + ["time_bin_start", "label"])
    )


def _time_bins(*, interval_minutes: int) -> pl.DataFrame:
    """Return one full-day time-bin table."""
    bin_duration_hours = interval_minutes / 60.0
    bin_starts = np.arange(0.0, 24.0, bin_duration_hours, dtype=float)
    return pl.DataFrame(
        {
            "time_bin_start": bin_starts,
            "time_bin_end": bin_starts + bin_duration_hours,
            "time_label": [
                f"{int(hour):02d}:{int(round((hour * 60.0) % 60.0)):02d}"
                for hour in bin_starts
            ],
        }
    )
