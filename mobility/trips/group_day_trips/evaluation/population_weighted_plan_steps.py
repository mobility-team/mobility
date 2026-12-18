from __future__ import annotations

import os
import pathlib
from typing import Any

import polars as pl

from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.cache_policy import CachePolicy
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.surveys import SurveyPlanAssets


def _get_demand_groups(population: Any) -> pl.DataFrame:
    """Return population weights grouped by the survey matching fields."""
    lau_to_city_category = pl.from_pandas(
        population.transport_zones.study_area._get()
        .drop("geometry", axis=1)[["local_admin_unit_id", "country", "urban_unit_category"]]
        .rename({"urban_unit_category": "city_category"}, axis=1)
    )
    return (
        pl.scan_parquet(population._get()["population_groups"])
        .rename(
            {
                "socio_pro_category": "csp",
                "transport_zone_id": "home_zone_id",
                "weight": "n_persons",
            }
        )
        .with_columns(home_zone_id=pl.col("home_zone_id").cast(pl.Int32))
        .join(lau_to_city_category.lazy(), on="local_admin_unit_id")
        .group_by(["country", "home_zone_id", "city_category", "csp", "n_cars"])
        .agg(pl.col("n_persons").sum())
        .collect(engine="streaming")
    )


def _weight_reference_observations(
    observations: pl.DataFrame, *, pool_city_categories: bool = False,
    pool_csp: bool = False, pool_car_ownership: bool = False,
) -> pl.DataFrame:
    """Normalize original respondent-day weights within each source segment."""
    segment_keys = ["survey_name", "country", "city_category", "csp", "n_cars"]
    day_keys = [*segment_keys, "individual_id", "day_id"]
    if pool_city_categories:
        segment_keys = [key for key in segment_keys if key != "city_category"]
    if pool_csp:
        segment_keys.remove("csp")
    if pool_car_ownership:
        segment_keys.remove("n_cars")
    # Count each respondent-day weight once, then apply it to every trip step.
    day_weights = (
        observations.group_by(day_keys)
        .agg(day_weight=pl.col("pondki").first())
        .group_by(segment_keys)
        .agg(segment_weight=pl.col("day_weight").sum())
    )
    return (
        observations
        .with_columns(day_weight=pl.col("pondki").first().over(day_keys))
        .join(day_weights, on=segment_keys)
        .with_columns(p_plan=pl.col("day_weight") / pl.col("segment_weight"))
        .drop(["day_weight", "segment_weight"])
    )


class PopulationWeightedPlanSteps(FileAsset):
    """Persist survey plan steps expanded and weighted by model demand groups."""
    cache_policy = CachePolicy.PERSISTENT


    def __init__(
        self,
        *,
        population: Any,
        survey_plan_assets: SurveyPlanAssets,
        is_weekday: bool,
    ) -> None:
        self.population = population
        self.survey_plan_assets = survey_plan_assets
        self.is_weekday = is_weekday
        project_folder = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"])
        cache_path = (
            project_folder
            / "group_day_trips"
            / f"population_weighted_plan_steps_{'weekday' if is_weekday else 'weekend'}.parquet"
        )
        inputs = {
            "version": 7,
            "population": population,
            "survey_plan_assets": survey_plan_assets,
            "is_weekday": is_weekday,
        }
        super().__init__(inputs, cache_path)

    def get_cached_asset(self) -> pl.LazyFrame:
        """Return the cached weighted plan-step table as a lazy parquet scan."""
        return pl.scan_parquet(self.cache_path)

    def create_and_get_asset(self) -> pl.LazyFrame:
        """Build and cache the population-weighted survey plan-step table."""
        demand_groups = _get_demand_groups(self.population)

        countries = demand_groups["country"].unique().sort().to_list()
        survey_plan_steps = self.survey_plan_assets.get_plan_steps().select(
            [
                "activity_seq_id",
                "time_seq_id",
                "is_weekday",
                "city_category",
                "csp",
                "n_cars",
                "seq_step_index",
                "activity",
                "mode",
                "is_anchor",
                "departure_time",
                "arrival_time",
                "next_departure_time",
                "duration_per_pers",
                "travel_time",
                "distance",
            ]
        )
        survey_plans = self.survey_plan_assets.get_plans().select(
            [
                "country",
                "activity_seq_id",
                "time_seq_id",
                "city_category",
                "csp",
                "n_cars",
                "is_weekday",
                "p_plan",
            ]
        )

        def get_col_values(df1: pl.DataFrame, df2: pl.DataFrame, col: str) -> list[Any]:
            series = pl.concat([df1.select(col), df2.select(col)]).to_series()
            return series.unique().sort().to_list()

        city_category_values = get_col_values(demand_groups, survey_plans, "city_category")
        csp_values = get_col_values(demand_groups, survey_plans, "csp")
        n_cars_values = get_col_values(demand_groups, survey_plans, "n_cars")
        activity_values = survey_plan_steps["activity"].unique().sort().to_list()
        mode_values = survey_plan_steps["mode"].unique().sort().to_list()

        demand_groups = demand_groups.with_columns(
            country=pl.col("country").cast(pl.Enum(countries)),
            city_category=pl.col("city_category").cast(pl.Enum(city_category_values)),
            csp=pl.col("csp").cast(pl.Enum(csp_values)),
            n_cars=pl.col("n_cars").cast(pl.Enum(n_cars_values)),
        )
        survey_plans = survey_plans.with_columns(
            country=pl.col("country").cast(pl.Enum(countries)),
            city_category=pl.col("city_category").cast(pl.Enum(city_category_values)),
            csp=pl.col("csp").cast(pl.Enum(csp_values)),
            n_cars=pl.col("n_cars").cast(pl.Enum(n_cars_values)),
        )
        survey_plan_steps = survey_plan_steps.with_columns(
            city_category=pl.col("city_category").cast(pl.Enum(city_category_values)),
            csp=pl.col("csp").cast(pl.Enum(csp_values)),
            n_cars=pl.col("n_cars").cast(pl.Enum(n_cars_values)),
            activity=pl.col("activity").cast(pl.Enum(activity_values)),
            mode=pl.col("mode").cast(pl.Enum(mode_values)),
        )
        survey_plan_steps = survey_plan_steps.filter(pl.col("is_weekday") == self.is_weekday).drop("is_weekday")
        survey_plans = (
            survey_plans
            .filter(pl.col("is_weekday") == self.is_weekday)
            .drop("is_weekday")
        )

        population_weighted_plan_steps = (
            demand_groups.join(survey_plans, on=["country", "city_category", "csp", "n_cars"])
            .with_columns(n_persons=pl.col("n_persons") * pl.col("p_plan"))
            .join(
                survey_plan_steps,
                on=["activity_seq_id", "time_seq_id", "city_category", "csp", "n_cars"],
                how="inner",
            )
            .select(
                [
                    "country",
                    "home_zone_id",
                    "city_category",
                    "csp",
                    "n_cars",
                    "activity_seq_id",
                    "time_seq_id",
                    "seq_step_index",
                    "activity",
                    "mode",
                    "is_anchor",
                    "departure_time",
                    "arrival_time",
                    "next_departure_time",
                    "duration_per_pers",
                    "travel_time",
                    "distance",
                    "n_persons",
                ]
            )
        )

        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        population_weighted_plan_steps.write_parquet(self.cache_path)
        return self.get_cached_asset()


class SurveyReferenceMatches(InMemoryAsset):
    """Match population groups to survey segments once, without expanding trips."""

    def __init__(self, population, reference_plan_assets, is_weekday):
        self.population = population
        self.reference_plan_assets = reference_plan_assets
        self.is_weekday = is_weekday
        super().__init__({"version": 1, "population": population,
                          "reference_plan_assets": reference_plan_assets, "is_weekday": is_weekday})

    def create_and_get_asset(self):
        observations = pl.concat([
            item["plan_steps"]._get().filter(pl.col("is_weekday") == self.is_weekday)
            .with_columns(country=pl.lit(item["survey"].inputs["parameters"].country),
                          survey_name=pl.lit(item["survey"].inputs["parameters"].survey_name))
            for item in self.reference_plan_assets
        ], how="diagonal_relaxed").filter(pl.col("pondki").is_finite() & (pl.col("pondki") > 0))
        levels = [
            ("exact", ["country", "city_category", "csp", "n_cars"], {}),
            ("fallback", ["country", "csp", "n_cars"], {"pool_city_categories": True}),
            ("fallback_car_ownership", ["country", "n_cars"],
             {"pool_city_categories": True, "pool_csp": True}),
            ("fallback_country", ["country"],
             {"pool_city_categories": True, "pool_csp": True, "pool_car_ownership": True}),
        ]
        remaining = _get_demand_groups(self.population)
        matches = []
        for label, keys, _ in levels:
            segments = observations.select(keys).unique()
            matches.append(remaining.join(segments, on=keys, how="semi").with_columns(support=pl.lit(label)))
            remaining = remaining.join(segments, on=keys, how="anti")
        matches.append(remaining.with_columns(support=pl.lit("uncovered")))
        return observations, pl.concat(matches), levels


class PopulationWeightedSurveyReferenceSteps(FileAsset):
    """Expand individual survey-day steps to demand groups for reference metrics."""
    cache_policy = CachePolicy.PERSISTENT


    def __init__(
        self,
        *,
        population: Any,
        survey_plan_assets: SurveyPlanAssets,
        is_weekday: bool,
        exhaustive_fallback: bool = False,
    ) -> None:
        self.population = population
        self.survey_plan_assets = survey_plan_assets
        self.reference_plan_assets = survey_plan_assets.get_reference_plan_assets_by_survey()
        self.is_weekday = is_weekday
        self.exhaustive_fallback = exhaustive_fallback
        self.matches = SurveyReferenceMatches(population, self.reference_plan_assets, is_weekday) if exhaustive_fallback else None
        project_folder = pathlib.Path(os.environ["MOBILITY_PROJECT_DATA_FOLDER"])
        cache_path = (
            project_folder
            / "group_day_trips"
            / f"population_weighted_survey_reference_steps_{'weekday' if is_weekday else 'weekend'}.parquet"
        )
        super().__init__(
            {
                "version": 3 if exhaustive_fallback else 2,
                "population": population,
                "reference_plan_assets": self.reference_plan_assets,
                "is_weekday": is_weekday,
                **({"matches": self.matches} if exhaustive_fallback else {}),
            },
            cache_path,
        )
        self.unsupported_demand_cache_path = self.cache_path.with_name(
            f"{self.cache_path.stem}_support.parquet"
        )

    def full_population_reference(self):
        """Use the broader fallback for full-population comparison outputs."""
        return PopulationWeightedSurveyReferenceSteps(
            population=self.population,
            survey_plan_assets=self.survey_plan_assets,
            is_weekday=self.is_weekday,
            exhaustive_fallback=True,
        )

    def full_population_matches(self):
        """Match all population groups without building expanded survey steps."""
        if self.matches is not None:
            return self.matches
        return SurveyReferenceMatches(self.population, self.reference_plan_assets, self.is_weekday)

    def get_cached_asset(self) -> pl.LazyFrame:
        """Return the cached respondent-day reference steps."""
        return pl.scan_parquet(self.cache_path)

    def assets_missing(self) -> bool:
        """Rebuild when either the steps or their support summary is missing."""
        return super().assets_missing() or not self.unsupported_demand_cache_path.exists()

    @property
    def unsupported_demand_mass(self) -> float:
        """Return the population weight in demand groups without survey support."""
        return float(self.population_coverage.filter(pl.col("support") == "uncovered")["n_persons"].sum() or 0.0)

    @property
    def population_coverage(self) -> pl.DataFrame:
        """Return population weights with exact, pooled, and no survey support."""
        if self.matches is not None:
            _, groups, _ = self.matches._get()
            return groups.group_by(["home_zone_id", "support"]).agg(pl.col("n_persons").sum()).sort(["home_zone_id", "support"])
        self._get()
        return pl.read_parquet(self.unsupported_demand_cache_path)

    def create_and_get_asset(self) -> pl.LazyFrame:
        """Weight each eligible respondent day within its survey segment."""
        demand_groups = _get_demand_groups(self.population)

        # Normalize each source survey independently, matching its p_plan values.
        observations = pl.concat(
            [
                item["plan_steps"]._get()
                .filter(pl.col("is_weekday") == self.is_weekday)
                .with_columns(
                    country=pl.lit(item["survey"].inputs["parameters"].country),
                    survey_name=pl.lit(item["survey"].inputs["parameters"].survey_name),
                )
                for item in self.reference_plan_assets
            ],
            how="diagonal_relaxed",
        )
        if self.exhaustive_fallback:
            observations = observations.filter(pl.col("pondki").is_finite() & (pl.col("pondki") > 0))
        # Broaden the pool in order, always keeping the configured country.
        levels = [
            ("exact", ["country", "city_category", "csp", "n_cars"], {}),
            ("fallback", ["country", "csp", "n_cars"], {"pool_city_categories": True}),
        ]
        if self.exhaustive_fallback:
            levels.extend([
                ("fallback_car_ownership", ["country", "n_cars"],
                 {"pool_city_categories": True, "pool_csp": True}),
                ("fallback_country", ["country"],
                 {"pool_city_categories": True, "pool_csp": True, "pool_car_ownership": True}),
            ])
        remaining = demand_groups
        weighted_parts = []
        coverage_parts = []
        for label, keys, options in levels:
            reference = _weight_reference_observations(observations, **options)
            segments = reference.select(keys).unique()
            matched = remaining.join(segments, on=keys, how="semi")
            remaining = remaining.join(segments, on=keys, how="anti")
            # Retain the population group's attributes when using pooled days.
            dropped = [column for column in ("city_category", "csp", "n_cars") if column not in keys]
            weighted_parts.append(matched.join(reference.drop(dropped), on=keys, how="inner"))
            coverage_parts.append(
                matched.group_by("home_zone_id").agg(pl.col("n_persons").sum())
                .with_columns(support=pl.lit(label))
            )
        coverage_parts.append(
            remaining.group_by("home_zone_id").agg(pl.col("n_persons").sum())
            .with_columns(support=pl.lit("uncovered"))
        )
        weighted = (
            pl.concat(weighted_parts, how="diagonal_relaxed")
            .with_columns(n_persons=pl.col("n_persons") * pl.col("p_plan"))
            .select(
                [
                    "country", "survey_name", "home_zone_id", "city_category", "csp", "n_cars",
                    "activity_seq_id", "time_seq_id", "day_id", "individual_id", "seq_step_index",
                    "activity", "mode", "is_anchor", "departure_time", "arrival_time",
                    "next_departure_time", "duration_per_pers", "travel_time", "distance", "n_persons",
                ]
            )
        )
        coverage = pl.concat(coverage_parts).sort(["home_zone_id", "support"])
        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        weighted.write_parquet(self.cache_path)
        coverage.write_parquet(self.unsupported_demand_cache_path)
        return self.get_cached_asset()
