"""Guéret and nearby rural communes, with car, walking and cycling."""

import mobility
import numpy as np

from .french import EMP_SOURCE, survey_outputs, survey_table_metadata

CENTER = "fr-23096"
RADIUS_KM = 12.0
SAMPLE_SIZE = 500
STEPS = 2
POPULATION_SEED = 2026
SIMULATION_SEED = 1877
WORKPLACE_SOURCE = {
    "name": "INSEE MOBPRO",
    "period": "2019",
    "geography": "France",
    "role": "reference",
    "related_model_input": "INSEE census job counts",
}


def _model(steps=STEPS):
    # The population asset samples with pandas, which uses NumPy's global generator.
    np.random.seed(POPULATION_SEED)
    zones = mobility.TransportZones(CENTER, radius=RADIUS_KM)
    population = mobility.Population(zones, sample_size=SAMPLE_SIZE)
    return mobility.PopulationGroupDayTrips(
        population=population,
        modes=[mobility.CarMode(zones), mobility.WalkMode(zones), mobility.BicycleMode(zones)],
        activities=[mobility.HomeActivity(), mobility.WorkActivity(), mobility.OtherActivity(population=population)],
        surveys=[mobility.EMPMobilitySurvey()],
        day_type="weekday",
        parameters=mobility.GroupDayTripsParameters(
            run=mobility.GroupDayTripsRunParameters(n_steps=steps, seed=SIMULATION_SEED),
            mode_sequences=mobility.GroupDayTripsModeSequenceParameters(mode_sequence_search_parallel=False),
            outputs=mobility.GroupDayTripsOutputParameters(checkpoint_each_step=True),
        ),
    )


def build_case(steps=STEPS, gtfs_file=None):
    model = _model(steps)
    batch = mobility.batch(
        **survey_outputs(model),
        workplace=mobility.outputs.usual_workplace_comparison(model, home_local_admin_unit_ids=[CENTER]),
    )
    tables = survey_table_metadata()
    tables["workplace.pairs"] = {
        "keys": ["scenario", "sensitivity_case", "day_type", "home", "workplace", "country", "count_basis"],
        "model_columns": ["model_people", "model_share"],
        "reference_columns": {"model_people": "reference_people", "model_share": "reference_share"},
        "units": {"model_people": "weighted employed residents", "model_share": "share of employed residents"},
        "share_columns": ["model_share"],
        "source_role": "reference",
    }
    tables["workplace.coverage"] = {
        "keys": ["scenario", "sensitivity_case", "day_type", "replication", "home", "country", "count_basis", "status"],
        "model_columns": ["work_sample_weight", "employed_residents", "unresolved_people", "reference_total"],
        "units": "weighted residents",
        "source_role": "coverage",
    }
    return batch, {
        "settings": {
            "center": CENTER,
            "radius_km": RADIUS_KM,
            "sample_size": SAMPLE_SIZE,
            "day_type": "weekday",
            "steps": steps,
            "population_seed": POPULATION_SEED,
            "simulation_seed": SIMULATION_SEED,
            "modes": ["car", "walk", "bicycle"],
            "activities": ["home", "work", "other"],
            "mode_sequence_search_parallel": False,
            "checkpoint_each_step": True,
        },
        "resolved_model_parameters": model.parameters.model_dump(mode="json"),
        "sources": [EMP_SOURCE, WORKPLACE_SOURCE],
        "tables": tables,
    }, model.population
