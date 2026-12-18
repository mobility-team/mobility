from contextlib import contextmanager
from contextvars import ContextVar

from pydantic import BaseModel

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.context import current_bindings
from mobility.runtime.assets.input_hashing import hash_inputs
from mobility.runtime.assets.graph import effective_inputs_hash
from mobility.runtime.assets.planning import PreviewRequiresExecution
from mobility.runtime.assets.resolver import asset_resolution_context, get_current_asset_resolver
from mobility.runtime.parameter_values import DEFAULT_SCENARIO
from mobility.runtime.scenarios import Scenario
from mobility.transport.costs.transport_costs import TransportCosts
from mobility.trips.group_day_trips.results.results import ResultRun


class GroupDayTripsCoordinator:
    """Own the pooled runs and validity checks for one configured model."""

    def __init__(self, model, build_pool, day_type_factory):
        self.model = model
        self.build_pool = build_pool
        self.day_type_factory = day_type_factory
        self.pools = {}
        self._run_contexts = None
        self._bound_input_identity = None
        self._bound_costs = None
        self._fixed_parameters_hash = hash_inputs({"parameters": model.parameters})
        self._fixed_scenarios = tuple(model.scenarios)
        self._fixed_scenario_definitions = hash_inputs({"scenarios": model.scenario_definitions})
        self._fixed_day_type = model.day_type
        self._fixed_replications = tuple(model.replications)
        self._fixed_sensitivities = hash_inputs({"cases": model.sensitivity_cases})
        self._fixed_expanded_scenarios = self._expanded_scenarios_hash()
        self._fixed_inputs = self._input_state()
        self._scope_validated = ContextVar("group_day_trips_scope_validated", default=False)

    def snapshot_state(self):
        """Save lazy execution state before binding a batch."""
        return (dict(self.pools), self._run_contexts,
                self._bound_input_identity, self._bound_costs)

    def restore_state(self, state):
        """Restore the state after a failed execution or temporary preview."""
        pools, self._run_contexts, self._bound_input_identity, self._bound_costs = state
        self.pools.clear()
        self.pools.update(pools)

    def preview_existing_pools(self, state):
        """Return previously built pools for source discovery after a failed preview."""
        return tuple(state[0].values())

    def preview_replaced_pool(self, state):
        """Whether binding replaced an existing pool during preview."""
        pools, _, identity, _ = state
        return bool(pools) and self._bound_input_identity != identity

    def _input_state(self):
        """Record model inputs and their current dependency values."""
        roots = [self.model.population, *self.model.modes, *self.model.activities, *self.model.surveys, self.model.parameters]
        assets = {}
        seen = set()

        def visit(value):
            if not isinstance(value, (Asset, BaseModel, dict, list, tuple, set)):
                return
            if id(value) in seen:
                return
            seen.add(id(value))
            if isinstance(value, Asset):
                assets[id(value)] = value.compute_inputs_hash()
                visit(value.inputs)
            elif isinstance(value, BaseModel):
                for field in type(value).model_fields:
                    visit(getattr(value, field))
            elif isinstance(value, dict):
                for key, item in value.items():
                    visit(key)
                    visit(item)
            else:
                for item in value:
                    visit(item)

        for root in roots:
            visit(root)
        identities = (
            id(self.model.population), tuple(map(id, self.model.modes)), tuple(map(id, self.model.activities)),
            tuple(map(id, self.model.surveys)), id(self.model.parameters),
        )
        return identities, assets

    def _expanded_scenarios_hash(self):
        return hash_inputs({"members": tuple(
            (item.scenario_id, item.computational_identity()) for item in self.model.expanded_scenarios
        )})

    def validate(self):
        """Reject changes that would leave a previously built pooled run stale."""
        if self._scope_validated.get():
            return
        if (hash_inputs({"parameters": self.model.parameters}) != self._fixed_parameters_hash
                or tuple(self.model.scenarios) != self._fixed_scenarios
                or hash_inputs({"scenarios": self.model.scenario_definitions}) != self._fixed_scenario_definitions
                or self.model.day_type != self._fixed_day_type
                or tuple(self.model.replications) != self._fixed_replications
                or hash_inputs({"cases": self.model.sensitivity_cases}) != self._fixed_sensitivities
                or self._expanded_scenarios_hash() != self._fixed_expanded_scenarios
                or self._input_state() != self._fixed_inputs):
            raise ValueError("The simulation scope has changed. Create a new PopulationGroupDayTrips.")

    @contextmanager
    def validated(self):
        """Validate once for one public operation, including its nested requests."""
        if self._scope_validated.get():
            yield
            return
        self.validate()
        token = self._scope_validated.set(True)
        try:
            yield
        finally:
            self._scope_validated.reset(token)

    def run_for_scenario(self, day_type, *, scenario=None, replication=0):
        """Find one member of a lazily created replication pool."""
        self.validate()
        model = self.model
        if scenario is None:
            scenario = DEFAULT_SCENARIO
        if isinstance(scenario, str):
            scenario = next((item for item in model.expanded_scenarios
                             if item.name == scenario and item.sensitivity_case is None), None)
        elif not isinstance(scenario, Scenario):
            scenario = None
        if (str(day_type) != str(model.day_type) or scenario is None
                or not any(item is scenario for item in model.expanded_scenarios)):
            raise ValueError("The requested run is not part of this simulation.")
        return self.pool_for_replication(replication).runs[scenario.scenario_id]

    def pool_for_replication(self, replication):
        if replication not in self.pools:
            self.pools[replication] = self.build_pool(
                self.model, self.model.parameters, self.day_type_factory(self.model.day_type),
                sorted(self.model.expanded_scenarios, key=lambda item: item.scenario_id), replication,
            )
        return self.pools[replication]

    def select_cost_schedules(self, costs):
        """Select and share the costs used at each scenario step."""
        variants = {}
        schedules = {}
        for scenario in self.model.expanded_scenarios:
            schedule = []
            for step in range(1, self.model.parameters.run.n_steps + 2):
                selected = costs.for_iteration(step, scenario=scenario)
                key = (effective_inputs_hash(selected),
                       tuple(effective_inputs_hash(mode) for mode in selected.modes))
                schedule.append(variants.setdefault(key, selected))
            schedules[scenario.scenario_id] = tuple(schedule)
        return schedules

    def bind_inputs(self):
        """Refresh pools when their selected cost asset identities change."""
        self.validate()
        modes = [mode.bind_for_execution() if hasattr(mode, "bind_for_execution") else mode
                 for mode in self.model.modes]
        costs = (self.model._transport_costs
                 if all(a is b for a, b in zip(modes, self.model.modes)) else TransportCosts(modes))
        schedules = self.select_cost_schedules(costs)
        def cost_identity(cost):
            return (type(cost), effective_inputs_hash(cost),
                    tuple(effective_inputs_hash(mode) for mode in cost.modes))

        inputs = tuple({cost_identity(cost): cost
                        for schedule in schedules.values() for cost in schedule}.values())
        identity = tuple((scenario.scenario_id,
                          tuple(cost_identity(cost) for cost in schedules[scenario.scenario_id]))
                         for scenario in self.model.expanded_scenarios)
        bindings = current_bindings.get()
        if bindings is not None:
            bindings[("group_day_trips_cost_schedules", id(self.model))] = schedules
        if identity != self._bound_input_identity and (
            self._bound_input_identity is not None or self.pools
        ):
            self.pools.clear()
            self._run_contexts = None
        self._bound_input_identity = identity
        self._bound_costs = costs
        return inputs

    def available_inputs(self):
        """Return inputs that can be described without resolving the others."""
        self.validate()
        inputs = {}
        for scenario in self.model.expanded_scenarios:
            for iteration in range(1, self.model.parameters.run.n_steps + 2):
                for mode in self.model.modes:
                    if not hasattr(mode, "for_iteration"):
                        continue
                    try:
                        asset = mode.for_iteration(iteration, scenario=scenario)
                    except PreviewRequiresExecution:
                        continue
                    inputs.setdefault((type(asset), asset.inputs_hash), asset)
        return tuple(inputs.values())

    @property
    def run_contexts(self):
        """Return the concrete runs for every configured scenario and replication."""
        with self.validated():
            if self._run_contexts is None:
                self._run_contexts = [
                    ResultRun(
                        run=self.run_for_scenario(self.model.day_type, scenario=scenario, replication=replication),
                        scenario_context=scenario, day_type=self.model.day_type, replication=replication,
                    )
                    for scenario in self.model.expanded_scenarios
                    for replication in self.model.replications
                ]
            return list(self._run_contexts)

    def remove(self):
        """Remove checkpoints for every replication, including unbuilt pools."""
        self.validate()
        # Building not-yet-created pools can require study-area metadata.
        # Give those private dependency reads the same resolver for removal.
        with asset_resolution_context(get_current_asset_resolver()):
            for replication in self.model.replications:
                for run in self.pool_for_replication(replication).runs.values():
                    run.remove()
        self.pools.clear()
        self._run_contexts = None
