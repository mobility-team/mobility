from __future__ import annotations

from typing import Any

import plotly.graph_objects as go
import polars as pl

from mobility.runtime.parameter_values import (
    SensitivityCase,
)
from mobility.trips.group_day_trips.results.metrics import (
    METRIC_SPECS,
    GroupDayTripsResultMetrics,
    MetricName,
)
from mobility.trips.group_day_trips.results.assets.person_metrics import SCOPE_COLUMNS


class SensitivityResult:
    """Sensitivity metric table with plotting helpers."""

    def __init__(self, table: pl.DataFrame, *, metric_column: str) -> None:
        self.table = table
        self.metric_column = metric_column

    def filter(self, *predicates, **constraints) -> "SensitivityResult":
        """Return a filtered sensitivity result."""
        return SensitivityResult(
            self.table.filter(*predicates, **constraints),
            metric_column=self.metric_column,
        )

    def plot_tornado(
        self,
        *,
        value_column: str = "gap",
        width: int = 760,
        height: int = 460,
    ) -> go.Figure:
        """Plot one tornado chart from a one-row-per-case sensitivity table."""
        values = self.table
        if values.is_empty():
            raise ValueError("No sensitivity rows are available to plot.")

        case_counts = values.group_by("sensitivity_case").len()
        repeated_cases = case_counts.filter(pl.col("len") > 1)
        if not repeated_cases.is_empty():
            raise ValueError(
                "Tornado charts need one row per sensitivity case. "
                "Filter the sensitivity table first, then call plot_tornado()."
            )

        plot_values = (
            values
            .with_columns(abs_value=pl.col(value_column).abs())
            .sort("abs_value")
        )
        labels = [
            f"{parameter} ({variation})"
            for parameter, variation in zip(
                plot_values["parameter"].to_list(),
                plot_values["variation"].to_list(),
            )
        ]
        fig = go.Figure()
        fig.add_bar(
            x=plot_values[value_column].to_list(),
            y=labels,
            orientation="h",
            marker_color="#2B6CB0",
        )
        fig.update_layout(
            title="Sensitivity tornado chart",
            width=width,
            height=height,
            xaxis_title=value_column.replace("_", " "),
            yaxis_title="Parameter variation",
            template="plotly_white",
        )
        return fig


class GroupDayTripsSensitivityAnalysis:
    """Sensitivity analysis for grouped day-trip results."""

    def __init__(
        self,
        *,
        setup: Any,
        scenarios: list[str],
    ) -> None:
        self.setup = setup
        self.scenarios = scenarios
        self.cases = setup.sensitivity_cases
        if len(self.cases) == 1:
            raise ValueError(
                "No sensitivity values were found. "
                "Use mobility.SensitivityValue.values(), "
                "mobility.SensitivityValue.relative(), or "
                "mobility.SensitivityValue.absolute() in the setup."
            )

    def trip_count(self, **kwargs) -> SensitivityResult:
        """Return trip-count sensitivity results."""
        return self.metric("trip_count", **kwargs)

    def travel_distance(self, **kwargs) -> SensitivityResult:
        """Return travel-distance sensitivity results."""
        return self.metric("travel_distance", **kwargs)

    def travel_time(self, **kwargs) -> SensitivityResult:
        """Return travel-time sensitivity results."""
        return self.metric("travel_time", **kwargs)

    def cost(self, **kwargs) -> SensitivityResult:
        """Return generalized-cost sensitivity results."""
        return self.metric("cost", **kwargs)

    def ghg_emissions(self, **kwargs) -> SensitivityResult:
        """Return greenhouse-gas-emission sensitivity results."""
        return self.metric("ghg_emissions", **kwargs)

    def metric(
        self,
        name: MetricName,
        *,
        day_type: str = "weekday",
        output: str = "table",
        **kwargs,
    ) -> SensitivityResult | go.Figure:
        """Return one metric compared to the base sensitivity case."""
        if output not in {"table", "tornado"}:
            raise ValueError('output should be either "table" or "tornado".')
        if "reference" in kwargs or "reference_view" in kwargs:
            raise ValueError(
                "Sensitivity metrics already compare each variation to the base case. "
                "Do not pass `reference` or `reference_view`."
            )
        if name not in METRIC_SPECS:
            raise ValueError(
                "Unknown metric name. Expected one of: "
                + ", ".join(sorted(METRIC_SPECS))
                + "."
            )

        spec = METRIC_SPECS[name]
        normalize_by = kwargs.get("normalize_by")
        metric_column = GroupDayTripsResultMetrics._metric_column(spec.quantity, normalize_by)
        results = self.setup
        if day_type != results.day_type or list(self.scenarios) != list(results.scenarios):
            raise ValueError("Sensitivity analysis must use the configured day type and scenarios.")
        if list(self.cases) != list(results.sensitivity_cases):
            raise ValueError("Sensitivity analysis must use the configured sensitivity cases.")
        per_replication_values = results._metric_builder.metric(
            name, output="table", per_replication=True, _require_completed_steps=True, **kwargs
        ).get()
        table = self._with_base_gap(per_replication_values, metric_column=metric_column)
        result = SensitivityResult(table, metric_column=metric_column)
        if output == "tornado":
            return result.plot_tornado()
        return result

    def _metadata(self) -> pl.DataFrame:
        """Return display metadata for non-base sensitivity cases."""
        rows = []
        for case in self.cases:
            if case is None:
                continue
            rows.append(
                {
                    "sensitivity_case": case.case_id,
                    "parameter": case.parameter_label or case.parameter_name,
                    "parameter_name": case.parameter_name,
                    "variation_type": case.variation_type,
                    "variation": case.variation_label,
                    "variation_value": case.variation_value,
                }
            )
        return pl.DataFrame(rows)

    def _with_base_gap(self, per_replication_values: pl.DataFrame, *, metric_column: str) -> pl.DataFrame:
        """Compare each case with the base for every replication and group."""
        reference_column = f"{metric_column}_reference"
        dimensions = [column for column in per_replication_values.columns
                      if column not in SCOPE_COLUMNS + [metric_column]]
        scope = ["scenario", "day_type", "step"]
        pair_keys = scope + ["replication", *dimensions]
        output_keys = ["scenario", "sensitivity_case", "day_type", "step", *dimensions]
        base = per_replication_values.filter(pl.col("sensitivity_case") == "base").select(
            *pair_keys, pl.col(metric_column).alias(reference_column)
        )
        paired = []
        for case in self.cases:
            if case is None:
                continue
            actual = per_replication_values.filter(pl.col("sensitivity_case") == case.case_id).select(
                *pair_keys, metric_column
            )
            all_values = pl.concat([actual.select(pair_keys), base.select(pair_keys)]).unique()
            domain = all_values.select(scope + ["replication"]).unique()
            if dimensions:
                groups = all_values.select(scope + dimensions).unique()
                domain = domain.join(groups, on=scope, how="inner")
            paired.append(
                domain.join(actual, on=pair_keys, how="left")
                .join(base, on=pair_keys, how="left")
                .with_columns(pl.col(metric_column).fill_null(0.0), pl.col(reference_column).fill_null(0.0),
                              pl.lit(case.case_id).alias("sensitivity_case"))
                .with_columns(
                    gap=pl.col(metric_column) - pl.col(reference_column),
                    relative_gap=pl.when(pl.col(reference_column) != 0)
                        .then((pl.col(metric_column) - pl.col(reference_column)) / pl.col(reference_column))
                        .otherwise(None),
                )
            )
        return (
            pl.concat(paired, how="diagonal_relaxed").group_by(output_keys)
            .agg(
                pl.col(metric_column).mean(),
                pl.col(metric_column).std().fill_null(0.0).alias(f"{metric_column}_std"),
                pl.col(reference_column).mean(),
                pl.col("gap").mean(), pl.col("gap").std().alias("gap_std"),
                pl.col("relative_gap").mean(), pl.col("relative_gap").std().alias("relative_gap_std"),
                pl.col("replication").n_unique().cast(pl.UInt32).alias("n_pairs"),
                pl.col("relative_gap").count().cast(pl.UInt32).alias("n_relative_pairs"),
            )
            .with_columns(pl.col("n_pairs").alias("n_replications"))
            .join(self._metadata(), on="sensitivity_case", how="left")
            .select("scenario", "sensitivity_case", "parameter", "parameter_name", "variation",
                    "variation_type", "variation_value", "day_type", "step", *dimensions,
                    metric_column, f"{metric_column}_std", "n_replications", reference_column,
                    "gap", "gap_std", "relative_gap", "relative_gap_std", "n_pairs", "n_relative_pairs")
            .sort(output_keys)
        )
