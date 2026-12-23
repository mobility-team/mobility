import mobility
from mobility.activities import HomeActivity, OtherActivity, WorkActivity
from mobility.runtime.scenarios import Scenario
from mobility.surveys.france import EMPMobilitySurvey
from mobility.trips.group_day_trips import (
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)
from mobility.trips.group_day_trips.results.results import GroupDayTripsResultPlanner


class _TestResultScope(GroupDayTripsResultPlanner):
    """Test adapter for exercising the internal result planner directly."""

    def __init__(self, *, model, **kwargs):
        self._model = model
        self.parameters = model.parameters
        super().__init__(**kwargs)
        self.tables = self._table_builder
        self.metrics = self._metric_builder
        self.diagnostics = self.tables

    def get_all(self, **requests):
        return self._execute_requests(requests)

    def _validate_model_scope(self):
        self._model._validate_model_scope()


def make_setup(test_data, *, n_steps=2, n_replications=1, record_events=False, sensitivity=False, congestion=False):
    zones = mobility.TransportZones(
        local_admin_unit_id=test_data["transport_zones_local_admin_unit_id"],
        radius=test_data["transport_zones_radius"],
    )
    population = mobility.Population(zones, sample_size=test_data["population_sample_size"])
    return PopulationGroupDayTrips(

        population=population,
        modes=[mobility.CarMode(
            zones, congestion=congestion, generalized_cost_parameters=mobility.GeneralizedCostParameters(
                cost_of_distance=mobility.ParameterValue.by_scenario(
                    default=(mobility.SensitivityValue.relative(0.1, [0.5], name="car_cost")
                             if sensitivity else 0.1),
                    project=(mobility.SensitivityValue.relative(0.2, [0.5], name="car_cost")
                             if sensitivity else 0.2),
                ),
            ),
        )],
        activities=[HomeActivity(), WorkActivity(), OtherActivity(population=population)],
        surveys=[EMPMobilitySurvey()],
        scenarios=[Scenario(name="default"), Scenario(name="project")],
        parameters=GroupDayTripsParameters(
            outputs={"cache_step_events": record_events},
            run=GroupDayTripsRunParameters(
                n_steps=n_steps, n_replications=n_replications,
                n_steps_per_cost_update=0,
                seed=108 if n_replications == 1 else 0,
                seeds=None if n_replications == 1 else [108, 109],
            ),
            destination_sequences=GroupDayTripsDestinationSequenceParameters(
                dest_prob_cutoff=0.9, cost_uncertainty_sd=1.0,
            ),
            mode_sequences=GroupDayTripsModeSequenceParameters(
                k_mode_sequences=3, mode_sequence_search_parallel=False,
            ),
        ),
    )


def _test_model(setup, day_type="weekday", *, scenarios=None, replication=None,
                replications=None, sensitivity_cases=None):
    """Build a fresh fixed cohort for engine and checkpoint tests."""
    selected = list(setup.scenarios if scenarios is None else scenarios)
    declarations = [
        scenario.model_copy(update={"enabled": scenario.name in selected})
        for scenario in setup.scenario_definitions.values()
    ]
    model = PopulationGroupDayTrips(
        population=setup.population, modes=setup.modes, activities=setup.activities,
        surveys=setup.surveys, parameters=setup.parameters, day_type=day_type,
        scenarios=declarations,
    )
    if sensitivity_cases is not None:
        assert list(model.sensitivity_cases) == list(sensitivity_cases)
    model._test_replication = replication
    model._test_replications = replications
    return model


def _test_run(model, day_type="weekday", *, scenario=None, sensitivity_case=None, replication=None):
    """Access one internal run while preserving its full coordinated cohort."""
    if replication is None:
        replication = getattr(model, "_test_replication", None)
    if sensitivity_case is not None:
        scenario = next(item for item in model.expanded_scenarios
                        if item.name == (scenario or "default") and item.sensitivity_case_id == sensitivity_case.case_id)
    return model._run_for_scenario(
        day_type, scenario=scenario, replication=0 if replication is None else replication,
    )


def _test_results(model, day_type="weekday", *, scenarios=None, sensitivity_cases=None,
                  replication=None, replications=None):
    """Build an internal result scope over the model's existing cohort."""
    if replication is None and replications is None:
        replication = getattr(model, "_test_replication", None)
        replications = getattr(model, "_test_replications", None)
    return _TestResultScope(
        model=model,
        run=model._run_for_scenario, day_type=day_type,
        expanded_scenarios=[item for item in model.expanded_scenarios
                            if item.name in (model.scenarios if scenarios is None else scenarios)
                            and item.sensitivity_case_id in {"base" if case is None else case.case_id
                                for case in (model.sensitivity_cases if sensitivity_cases is None else sensitivity_cases)}],
        n_replications=model.n_replications, replication=replication, replications=replications,
    )
