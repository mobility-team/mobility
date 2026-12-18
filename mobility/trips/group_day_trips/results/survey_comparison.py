"""Prepare full-population survey values for trip-metric tables."""

import polars as pl

from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.trips.group_day_trips.evaluation.population_weighted_plan_steps import _weight_reference_observations

from .assets.person_metrics import RESULT_COLUMNS, inner_zone_ids, with_analysis_dimensions


SURVEY_PERIODS = {"fr-EMP-2019": "2018–2019", "fr-ENTD-2008": "2007–2008"}
QUANTITIES = ["trip_count", "travel_distance", "travel_time"]


class SurveyTripReference(InMemoryAsset):
    """Reduce weighted survey days once for all trip metrics of a given scope."""

    def __init__(self, *, matches, surveys, day_type, dimension, inner_zones=None):
        self.matches = matches
        self.surveys = tuple(surveys)
        self.day_type = day_type
        self.dimension = dimension
        self.inner_zones = inner_zones
        self.sources = [
            {
                "name": parameters.survey_name,
                "country": parameters.country,
                "period": SURVEY_PERIODS.get(parameters.survey_name),
                "role": "input",
            }
            for survey in self.surveys
            for parameters in [survey.inputs["parameters"]]
        ]
        super().__init__({
            "version": 4, "matches": matches, "surveys": self.surveys,
            "day_type": day_type, "dimension": dimension, "inner_zones": inner_zones,
        })

    def _immobility(self):
        """Read the published fraction of residents staying home by country and CSP."""
        column = "immobility_weekday" if self.day_type == "weekday" else "immobility_weekend"
        rates = []
        for survey in self.surveys:
            data = survey._get().get("p_immobility")
            if data is not None and column in data.columns:
                rates.append(pl.from_pandas(data.reset_index()).select(
                    pl.lit(survey.inputs["parameters"].country).alias("country"),
                    pl.col("csp").cast(pl.String),
                    pl.col(column).cast(pl.Float64).alias("p_immobility"),
                ))
        if rates:
            return pl.concat(rates).lazy()
        return pl.LazyFrame(schema={"country": pl.String, "csp": pl.String, "p_immobility": pl.Float64})

    def create_and_get_asset(self):
        observations, groups, levels = self.matches._get()
        if self.inner_zones is not None:
            zones = inner_zone_ids(self.inner_zones).rename({"transport_zone_id": "home_zone_id"})
            groups = groups.with_columns(pl.col("home_zone_id").cast(pl.String)).join(
                zones, on="home_zone_id", how="semi",
            )
        coverage = groups.group_by(["home_zone_id", "support"]).agg(pl.col("n_persons").sum())
        population = float(coverage["n_persons"].sum() or 0)
        uncovered = float(coverage.filter(pl.col("support") == "uncovered")["n_persons"].sum() or 0)

        # Current survey preparation retains mobile diaries only. Its separate
        # immobility estimate adjusts the mobile weights to the population.
        immobility = self._immobility()
        parts = []
        for label, keys, options in levels:
            selected = groups.filter(pl.col("support") == label)
            if selected.is_empty():
                continue
            reference = _weight_reference_observations(observations, **options).lazy()
            # Survey sequence IDs start at zero and all retained diaries are mobile.
            reference = reference.rename({"travel_time": "time"})
            reference = with_analysis_dimensions(reference, [self.dimension] if self.dimension else [])
            dimensions = [self.dimension] if self.dimension and self.dimension not in keys else []
            # Reduce each survey segment before joining population groups.
            reduced = reference.group_by(keys + dimensions).agg(
                trip_count=pl.col("p_plan").sum(),
                travel_distance=(pl.col("distance") * pl.col("p_plan")).sum(),
                travel_time=(pl.col("time") * pl.col("p_plan")).sum(),
            )
            weighted = (selected.lazy().join(reduced, on=keys, how="inner")
                        .with_columns(pl.col("country", "csp").cast(pl.String))
                        .join(immobility, on=["country", "csp"], how="left")
                        .with_columns(mobile_fraction=pl.when(pl.col("p_immobility").is_between(0.0, 1.0))
                                      .then(1.0 - pl.col("p_immobility"))))
            if self.dimension is None:
                weighted = weighted.with_columns(all_residents=pl.lit(True))
            group = [self.dimension] if self.dimension else ["all_residents"]
            parts.append(weighted.group_by(group).agg(
                *[(pl.col(quantity) * pl.col("n_persons") * pl.col("mobile_fraction")).sum().alias(quantity)
                  for quantity in QUANTITIES],
                missing_immobility=pl.col("mobile_fraction").is_null().any(),
            ).collect())
        group = [self.dimension] if self.dimension else ["all_residents"]
        if parts:
            totals = pl.concat(parts).group_by(group).agg(
                *[pl.col(quantity).sum() for quantity in QUANTITIES],
                pl.col("missing_immobility").any(),
            )
        else:
            totals = pl.DataFrame(schema={group[0]: pl.Boolean if self.dimension is None else pl.String,
                                           **{quantity: pl.Float64 for quantity in QUANTITIES},
                                           "missing_immobility": pl.Boolean})
        status = "population_uncovered" if uncovered > 1e-8 or population == 0 else (
            "immobility_unavailable" if totals["missing_immobility"].any() else "available")
        return totals.select(group + QUANTITIES), population, status, status == "available" and not totals.is_empty(), ((population - uncovered) / population if population else None)



def survey_comparison_table(values, reference, quantity, metric_column, normalize_by):
    """Add the same survey estimate to each matching model scope."""
    totals, population, status, uses_immobility, coverage = reference._get()
    survey_column = f"{metric_column}_reference"
    if reference.dimension is None:
        values = values.with_columns(all_residents=pl.lit(True))
    key = reference.dimension or "all_residents"
    denominator = totals[quantity].sum() if normalize_by == "metric_total" else population
    available = status == "available"
    survey_value = pl.col("_survey_total").fill_null(0.0)
    if normalize_by is not None:
        available = available and bool(denominator)
        if status == "available" and not available:
            status = "zero_survey_total" if normalize_by == "metric_total" else "population_uncovered"
        if available:
            survey_value = survey_value / denominator
    if not available:
        survey_value = pl.lit(None, dtype=pl.Float64)
    values = (
        values.join(totals.select(key, pl.col(quantity).alias("_survey_total")), on=key, how="left", nulls_equal=True)
        .with_columns(
            survey_value.alias(survey_column),
            reference_status=pl.lit(status),
            reference_coverage=pl.lit(coverage, dtype=pl.Float64),
            reference_sources=pl.lit(reference.sources, dtype=pl.List(pl.Struct({
                "name": pl.String, "country": pl.String, "period": pl.String, "role": pl.String,
            }))),
            reference_uses_immobility_estimate=pl.lit(uses_immobility),
        )
    )
    gap = pl.col(metric_column) - pl.col(survey_column)
    if normalize_by == "metric_total":
        differences = [(100.0 * gap).alias("gap_pp")]
    else:
        differences = [
            gap.alias("gap"),
            pl.when(pl.col(survey_column) != 0).then(gap / pl.col(survey_column)).alias("relative_gap"),
        ]
    return (
        values.with_columns(*differences)
        .drop("_survey_total", *(["all_residents"] if reference.dimension is None else []))
        .sort(RESULT_COLUMNS + ([reference.dimension] if reference.dimension else []))
    )
