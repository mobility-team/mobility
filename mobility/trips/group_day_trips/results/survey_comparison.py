"""Prepare full-population survey values for trip-metric tables."""

import polars as pl

from mobility.runtime.assets.in_memory_asset import InMemoryAsset

from .assets.person_metrics import RESULT_COLUMNS, inner_zone_ids, with_analysis_dimensions


SURVEY_PERIODS = {"fr-EMP-2019": "2018–2019", "fr-ENTD-2008": "2007–2008"}
QUANTITIES = ["trip_count", "travel_distance", "travel_time"]


class SurveyTripReference(InMemoryAsset):
    """Reduce weighted survey days once for all trip metrics of a given scope."""

    def __init__(self, *, reference_steps, surveys, day_type, dimension, inner_zones=None):
        self.reference_steps = reference_steps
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
            "version": 1, "reference_steps": reference_steps, "surveys": self.surveys,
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
        steps = self.reference_steps._get()
        coverage = self.reference_steps.population_coverage
        if self.inner_zones is not None:
            zones = inner_zone_ids(self.inner_zones).rename({"transport_zone_id": "home_zone_id"})
            coverage = coverage.with_columns(pl.col("home_zone_id").cast(pl.String)).join(
                zones, on="home_zone_id", how="semi",
            )
            steps = steps.with_columns(pl.col("home_zone_id").cast(pl.String)).join(
                zones.lazy(), on="home_zone_id", how="semi",
            )
        population = float(coverage["n_persons"].sum() or 0)
        uncovered = float(coverage.filter(pl.col("support") == "uncovered")["n_persons"].sum() or 0)

        # Some surveys store travel diaries only for mobile respondents. Use
        # their separate immobility estimates when explicit stay-home days
        # did not already take part in the respondent-day weighting.
        group_keys = ["country", "home_zone_id", "city_category", "csp", "n_cars"]
        steps = steps.with_columns(pl.col("country", "csp").cast(pl.String))
        steps = (
            steps.with_columns(
                includes_stay_home=(pl.col("activity_seq_id") == 0).any().over(group_keys),
            )
            .filter(pl.col("activity_seq_id") != 0)
            .join(self._immobility(), on=["country", "csp"], how="left")
            .with_columns(
                mobile_fraction=pl.when(pl.col("includes_stay_home")).then(1.0)
                .when(pl.col("p_immobility").is_between(0.0, 1.0))
                .then(1.0 - pl.col("p_immobility")),
            )
        )
        if "travel_time" in steps.collect_schema():
            steps = steps.rename({"travel_time": "time"})
        steps = with_analysis_dimensions(steps, [self.dimension] if self.dimension else [])
        group = [self.dimension] if self.dimension else ["all_residents"]
        if self.dimension is None:
            steps = steps.with_columns(all_residents=pl.lit(True))
        totals = (
            steps.group_by(group)
            .agg(
                trip_count=(pl.col("n_persons") * pl.col("mobile_fraction")).sum(),
                travel_distance=(pl.col("distance") * pl.col("n_persons") * pl.col("mobile_fraction")).sum(),
                travel_time=(pl.col("time") * pl.col("n_persons") * pl.col("mobile_fraction")).sum(),
                missing_immobility=pl.col("mobile_fraction").is_null().any(),
                uses_immobility=(~pl.col("includes_stay_home")).any(),
            )
            .collect()
        )
        status = "available"
        if uncovered > 1e-8 or population == 0:
            status = "population_uncovered"
        elif totals["missing_immobility"].any():
            status = "immobility_unavailable"
        return totals.select(group + QUANTITIES), population, status, bool(totals["uses_immobility"].any())


def survey_comparison_table(values, reference, quantity, metric_column, normalize_by):
    """Add the same survey estimate to each matching model scope."""
    totals, population, status, uses_immobility = reference._get()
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
