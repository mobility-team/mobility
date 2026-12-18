"""Describe surveys used as inputs to comparison outputs."""

import polars as pl


SURVEY_PERIODS = {"fr-EMP-2019": "2018–2019", "fr-ENTD-2008": "2007–2008"}
SOURCE_TYPE = pl.List(pl.Struct({
    "name": pl.String, "country": pl.String, "period": pl.String, "role": pl.String,
}))


def survey_sources(surveys):
    """Return the names and known periods of the configured input surveys."""
    return [
        {"name": parameters.survey_name, "country": parameters.country,
         "period": SURVEY_PERIODS.get(parameters.survey_name), "role": "input"}
        for survey in surveys for parameters in [survey.inputs["parameters"]]
    ]
