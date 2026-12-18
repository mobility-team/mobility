"""Troyes weekday trips with the TCAT public bus timetable."""

from pathlib import Path

import mobility
import numpy as np

from .french import EMP_SOURCE, prepare_french_inputs, survey_outputs, survey_table_metadata

CENTER = "fr-10387"
RADIUS_KM = 8.0
SAMPLE_SIZE = 750
STEPS = 2
POPULATION_SEED = 2026
SIMULATION_SEED = 1877
SERVICE_DATE = "2026-12-01"
GTFS_FILENAME = "tcat-2026-11-23.zip"
GTFS_SHA256 = "b432a120e40c4382c78377d68fe44feb828bcb7a3bca2c8858931c79d0900957"
GTFS_ARCHIVE = (
    "https://transport-data-gouv-fr-resource-history-prod.cellar-c2.services.clever-cloud.com/"
    "79847/79847.20261123.091216.664240.zip"
)
REQUIRED_INPUTS = {f"inputs/{GTFS_FILENAME}": GTFS_SHA256}


def _model(inputs_dir: Path):
    timetable = inputs_dir / GTFS_FILENAME
    if not timetable.is_file():
        raise FileNotFoundError(f"Missing TCAT archive {timetable}. Stage the pinned archive from {GTFS_ARCHIVE}.")

    np.random.seed(POPULATION_SEED)
    zones = mobility.TransportZones(CENTER, radius=RADIUS_KM)
    population = mobility.Population(zones, sample_size=SAMPLE_SIZE)
    modes = [mobility.CarMode(zones), mobility.WalkMode(zones), mobility.BicycleMode(zones)]
    public_transport = mobility.PublicTransportMode(
        zones,
        mode_registry=mobility.ModeRegistry(modes),
        routing_parameters=mobility.PublicTransportRoutingParameters(
            gtfs_source="files",
            gtfs_files=[str(timetable)],
            gtfs_service_start_date=SERVICE_DATE,
            gtfs_service_end_date=SERVICE_DATE,
        ),
    )
    return mobility.PopulationGroupDayTrips(
        population=population,
        modes=[*modes, public_transport],
        activities=[mobility.HomeActivity(), mobility.WorkActivity(), mobility.OtherActivity(population=population)],
        surveys=[mobility.EMPMobilitySurvey()],
        day_type="weekday",
        parameters=mobility.GroupDayTripsParameters(
            run=mobility.GroupDayTripsRunParameters(n_steps=STEPS, seed=SIMULATION_SEED),
            mode_sequences=mobility.GroupDayTripsModeSequenceParameters(mode_sequence_search_parallel=False),
            outputs=mobility.GroupDayTripsOutputParameters(checkpoint_each_step=True),
        ),
    )


def build_case(inputs_dir: Path):
    model = _model(inputs_dir)
    return mobility.batch(**survey_outputs(model)), {
        "settings": {
            "center": CENTER,
            "radius_km": RADIUS_KM,
            "sample_size": SAMPLE_SIZE,
            "day_type": "weekday",
            "steps": STEPS,
            "population_seed": POPULATION_SEED,
            "simulation_seed": SIMULATION_SEED,
            "modes": ["car", "walk", "bicycle", "public_transport"],
            "activities": ["home", "work", "other"],
            "mode_sequence_search_parallel": False,
            "checkpoint_each_step": True,
            "service_date": SERVICE_DATE,
        },
        "resolved_model_parameters": model.parameters.model_dump(mode="json"),
        "sources": [
            EMP_SOURCE,
            {"name": "TCAT", "period": SERVICE_DATE, "archive": GTFS_ARCHIVE, "sha256": GTFS_SHA256, "role": "input"},
        ],
        "tables": survey_table_metadata(),
    }


def prepare_inputs(inputs_dir: Path):
    prepare_french_inputs(_model(inputs_dir))
