"""Outputs and preparation shared by the French benchmark cases."""

import mobility


EMP_SOURCE = {"name": "EMP", "period": "2018–2019", "geography": "France", "role": "input"}
TRIP_SCOPE = ["scenario", "sensitivity_case", "day_type", "step"]
COVERAGE_COUNTS = [
    "exact_match_population",
    "fallback_population",
    "fallback_city_population",
    "fallback_car_ownership_population",
    "fallback_country_population",
    "uncovered_population",
]


def survey_table(column, unit, dimensions=(), *, share=False):
    """Describe the scope and value columns of a survey comparison."""
    return {
        "keys": [*TRIP_SCOPE, *dimensions],
        "model_columns": [column],
        "reference_columns": {column: f"{column}_reference"},
        "units": {column: unit},
        "source_role": "input",
        "share_columns": [column] if share else [],
    }


def survey_table_metadata():
    return {
        "trip_rate": survey_table("trip_count_per_person", "trips per represented resident"),
        "mode_share": survey_table("trip_count_share", "share of represented trips", ["mode"], share=True),
        "distance_per_person": survey_table("travel_distance_per_person", "km per represented resident"),
        "time_per_person": survey_table("travel_time_per_person", "hours per represented resident"),
        "immobility": survey_table(
            "p_immobility", "share of represented residents", ["country", "csp"], share=True,
        ),
        "survey_coverage": {
            "keys": ["home_zone_id"],
            "model_columns": COVERAGE_COUNTS,
            "units": "represented residents",
            "source_role": "input",
        },
    }


def survey_outputs(model):
    """Declare the same travel indicators for each French case."""
    survey = {"compare_with": "survey"}
    per_person = {**survey, "normalize_by": "person_count"}
    return {
        "trip_rate": mobility.outputs.trip_count(model, **per_person),
        "mode_share": mobility.outputs.trip_count(
            model, by_variable="mode", normalize_by="metric_total", **survey,
        ),
        "distance_per_person": mobility.outputs.travel_distance(model, **per_person),
        "time_per_person": mobility.outputs.travel_time(model, **per_person),
        "immobility": mobility.outputs.immobility(model, **survey),
        "survey_coverage": mobility.outputs.survey_reference_population_coverage(model),
    }


def prepare_french_inputs(model, **additional_inputs):
    """Prepare reusable assets without requesting measured simulation results."""
    # The free-flow costs output prepares routing inputs without advancing a day.
    mobility.batch(
        population=mobility.outputs.asset(model.population),
        survey=mobility.outputs.asset(model.surveys[0]),
        survey_coverage=mobility.outputs.survey_reference_population_coverage(model),
        free_flow_costs=mobility.outputs.transport_costs(model, steps=1),
        **additional_inputs,
    ).compute()
