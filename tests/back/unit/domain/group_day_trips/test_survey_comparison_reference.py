from types import SimpleNamespace

import pandas as pd
import polars as pl
import pytest

from mobility.trips.group_day_trips.results.survey_comparison import SurveyTripReference, survey_comparison_table


class ReferenceMatches:
    def __init__(self, rows, coverage, *, categorical_csp=False):
        countries = rows["country"].to_list() if rows.height else ["fr"]
        self.groups = pl.DataFrame(coverage).with_columns(
            country=pl.Series(countries), csp=pl.lit("A"), city_category=pl.lit("city"), n_cars=pl.lit("1"),
        )
        self.rows = rows.with_row_index("day_id").with_columns(
            individual_id=pl.col("day_id"), survey_name=pl.col("country"), pondki=pl.lit(1.0),
            city_category=pl.lit("city"), n_cars=pl.lit("1"),
        )
        if categorical_csp:
            self.rows = self.rows.with_columns(pl.col("csp").cast(pl.Enum(["A"])))
            self.groups = self.groups.with_columns(pl.col("csp").cast(pl.Enum(["A"])))

    def _get(self):
        keys = ["country", "city_category", "csp", "n_cars"]
        return self.rows, self.groups, [("exact", keys, {}), ("fallback_country", keys, {})]


class Survey:
    def __init__(self, country, rate):
        self.inputs = {"parameters": SimpleNamespace(country=country, survey_name=country)}
        self.rate = rate

    def _get(self):
        if self.rate is None:
            return {}
        return {"p_immobility": pd.DataFrame({"csp": ["A"], "immobility_weekday": [self.rate]}).set_index("csp")}


def reference(rows, coverage, surveys, *, categorical_csp=False):
    asset = object.__new__(SurveyTripReference)
    asset.matches = ReferenceMatches(rows, coverage, categorical_csp=categorical_csp)
    asset.surveys = surveys
    asset.day_type = "weekday"
    asset.dimension = None
    asset.inner_zones = None
    return asset.create_and_get_asset()


@pytest.mark.parametrize("categorical_csp", [False, True])
def test_cross_border_uses_each_country_immobility_estimate(categorical_csp):
    rows = pl.DataFrame({
        "country": ["fr", "ch"], "csp": ["A", "A"], "activity_seq_id": [0, 1],
        "n_persons": [100.0, 40.0], "distance": [2.0, 5.0], "travel_time": [1.0, 2.0],
    })
    coverage = {"home_zone_id": [1, 2], "support": ["exact", "fallback_country"], "n_persons": [100.0, 40.0]}
    totals, population, status, estimated, fraction = reference(
        rows, coverage, [Survey("fr", 0.2), Survey("ch", 0.5)], categorical_csp=categorical_csp,
    )
    assert (population, status, estimated, fraction) == (140.0, "available", True, 1.0)
    assert totals["trip_count"].item() == pytest.approx(100.0)
    assert totals["travel_distance"].item() == pytest.approx(260.0)


@pytest.mark.parametrize("missing_days", [False, True])
def test_unavailable_survey_inputs_are_not_zero(missing_days):
    rows = pl.DataFrame({
        "country": ["fr"], "csp": ["A"], "activity_seq_id": [1],
        "n_persons": [10.0], "distance": [2.0], "travel_time": [1.0],
    })
    if missing_days:
        rows = rows.head(0)
    coverage = {"home_zone_id": [1], "support": ["uncovered" if missing_days else "exact"], "n_persons": [10.0]}
    result = reference(rows, coverage, [Survey("fr", None)])
    _, population, status, _, fraction = result
    assert fraction == (0.0 if missing_days else 1.0)
    assert population == 10.0
    assert status == ("population_uncovered" if missing_days else "immobility_unavailable")
    comparison = SimpleNamespace(dimension=None, sources=[], _get=lambda: result)
    model = pl.DataFrame({
        "scenario": ["base"], "sensitivity_case": ["base"], "day_type": ["weekday"],
        "step": [1], "trip_count": [5.0],
    })
    table = survey_comparison_table(model, comparison, "trip_count", "trip_count", None)
    assert table["trip_count"].item() == 5.0
    assert table["trip_count_reference"].item() is None
    assert table["gap"].item() is None
