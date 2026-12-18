"""Trip comparisons use the same units in plots and fit summaries."""

import polars as pl
import pytest

from mobility.trips.group_day_trips.results.comparison_formats import comparison_plot
from mobility.trips.group_day_trips.results.comparison_units import trip_comparison_unit
from mobility.trips.group_day_trips.results.survey_metadata import survey_sources


@pytest.mark.parametrize("quantity,normalization,expected", [
    ("trip_count", None, "represented trips"),
    ("travel_distance", None, "person-km"),
    ("travel_time", None, "person-hours"),
    ("trip_count", "person_count", "trips per person"),
    ("travel_distance", "person_count", "km per person"),
    ("travel_time", "person_count", "hours per person"),
    ("trip_count", "metric_total", "share"),
])
def test_plot_and_fit_use_the_same_trip_units(quantity, normalization, expected):
    suffix = "_per_person" if normalization == "person_count" else "_share" if normalization == "metric_total" else ""
    metric = quantity + suffix
    gap = "gap_pp" if normalization == "metric_total" else "gap"
    values = pl.DataFrame({metric: [1.0], metric + "_reference": [0.5], gap: [0.5]})
    figure = comparison_plot(values, metric=metric, dimension=None, reference="Survey",
                             normalize_by=normalization, width=600, height=400)
    assert figure.layout.yaxis.title.text == expected == trip_comparison_unit(quantity, normalization)


def test_survey_source_keeps_known_period_and_input_role():
    from types import SimpleNamespace

    survey = SimpleNamespace(inputs={"parameters": SimpleNamespace(survey_name="fr-EMP-2019", country="fr")})
    assert survey_sources([survey]) == [
        {"name": "fr-EMP-2019", "country": "fr", "period": "2018–2019", "role": "input"}
    ]
