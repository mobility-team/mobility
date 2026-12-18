"""Combine declared comparison tables without computing another model run."""

import polars as pl

from mobility.runtime.assets.in_memory_asset import InMemoryAsset


class FitSummaryAsset(InMemoryAsset):
    """Keep the scope and values from each comparison as separate rows."""

    def __init__(self, components):
        super().__init__({"version": 1, "components": tuple(components)})

    def create_and_get_asset(self):
        frames = []
        for name, kind, normalization, role, metric in self.components:
            table = metric._get()
            if isinstance(table, pl.LazyFrame):
                table = table.collect()
            value = kind + ("_per_person" if normalization == "person_count" else "_share" if normalization == "metric_total" else "")
            reference = value + "_reference"
            gap = "gap_pp" if normalization == "metric_total" else "gap"
            if not {value, reference, gap}.issubset(table.columns):
                raise ValueError(f"Comparison {name!r} did not return model, reference and gap columns.")
            units = {"trip_count": "represented trips", "travel_distance": "person-km", "travel_time": "person-hours"}
            unit = "share" if normalization == "metric_total" else units[kind]
            if normalization == "person_count":
                unit = {"trip_count": "trips per person", "travel_distance": "km per person", "travel_time": "hours per person"}[kind]
            available = pl.col(value).is_finite() & pl.col(reference).is_finite() & pl.col(gap).is_finite()
            if "reference_status" in table.columns:
                available = available & (pl.col("reference_status") == "available")
            coverage = pl.col("reference_coverage").cast(pl.Float64) if "reference_coverage" in table.columns else pl.lit(None, dtype=pl.Float64)
            source_role = (pl.col("reference_sources").list.eval(pl.element().struct.field("role")).list.unique().list.join(", ")
                           if role == "survey" and "reference_sources" in table.columns
                           else pl.lit("scenario_baseline" if role == "scenario_baseline" else None, dtype=pl.String))
            frames.append(table.with_columns(
                component=pl.lit(name), metric=pl.lit(kind), model_value=pl.col(value).cast(pl.Float64),
                reference_value=pl.col(reference).cast(pl.Float64), difference=pl.col(gap).cast(pl.Float64),
                value_unit=pl.lit(unit), difference_unit=pl.lit("percentage points" if gap == "gap_pp" else unit),
                source_role=source_role, available=available.fill_null(False),
                coverage=coverage,
            ).drop(value, reference, gap))
        return pl.concat(frames, how="diagonal_relaxed")
