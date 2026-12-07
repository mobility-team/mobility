"""Step selection and completed-step lookup for result requests."""

from mobility.trips.group_day_trips.core.pooled_run_result import current_pooled_run_result


def comparison_selection(model, *, reference, steps, scenarios, replication_pairs):
    """Resolve comparison scopes and one-to-one replication pairs."""
    from .plots import select_scenarios

    selected_steps = model.selected_iterations(steps)
    selected_scenarios = select_scenarios(model, scenarios)
    reference_model = reference_scenario = reference_case = None
    if reference is not None:
        if isinstance(reference, tuple) and len(reference) in (2, 3) and reference[0] == "scenario":
            reference_model, reference_scenario = model, reference[1]
            if len(reference) == 3:
                reference_case = reference[2]
        elif isinstance(reference, tuple) and len(reference) == 4 and reference[0] == "model":
            _, reference_model, reference_scenario, reference_case = reference
        else:
            raise ValueError("reference must select a scenario or an independent model.")
        if not hasattr(reference_model, "_metric_builder") or not hasattr(reference_model, "_validate_model_scope"):
            raise TypeError("A model reference needs a configured PopulationGroupDayTrips.")
        reference_model._validate_model_scope()
        if reference_model.day_type != model.day_type:
            raise ValueError("Compared models must use the same day type.")
        if not isinstance(reference_scenario, str) or (reference_case is not None and not isinstance(reference_case, str)):
            raise TypeError("The reference scenario and case must be names.")
        if any(step > reference_model.last_iteration for step in selected_steps):
            raise ValueError("The reference model does not contain every selected step.")
        needed = ({reference_case} if reference_case is not None else
                  {item.sensitivity_case_id for item in model.expanded_scenarios if item.name in selected_scenarios})
        available = {item.sensitivity_case_id for item in reference_model.expanded_scenarios
                     if item.name == reference_scenario}
        if not needed <= available:
            raise ValueError("The reference scenario is missing a selected sensitivity case.")
        if reference_model is model and reference_case is None:
            selected_scenarios = [name for name in selected_scenarios if name != reference_scenario]
            if not selected_scenarios:
                raise ValueError("A comparison needs at least one non-reference scenario.")
    elif replication_pairs is not None:
        raise ValueError("replication_pairs requires a reference.")

    if replication_pairs is None:
        pairs = [(replication, replication) for replication in model.replications]
    else:
        if not isinstance(replication_pairs, (list, tuple)) or not replication_pairs:
            raise ValueError("replication_pairs must be a non-empty list of pairs.")
        if any(not isinstance(pair, (list, tuple)) or len(pair) != 2
               or any(type(value) is not int for value in pair) for pair in replication_pairs):
            raise TypeError("Each replication pair must contain two integer indices.")
        pairs = [tuple(pair) for pair in replication_pairs]
    if len({left for left, _ in pairs}) != len(pairs) or len({right for _, right in pairs}) != len(pairs):
        raise ValueError("Replication pairs must be one-to-one.")
    if any(left not in model.replications or (reference_model is not None and right not in reference_model.replications)
           for left, right in pairs):
        raise ValueError("A selected replication is absent from one of the compared models.")
    return selected_steps, selected_scenarios, reference_model, reference_scenario, reference_case, pairs


def validate_iterations(iterations, last_iteration):
    """Return a validated iteration selector."""
    if isinstance(iterations, str):
        if iterations in {"last", "all"}:
            return iterations
        raise ValueError(
            'steps should be "last", "all", one step number, '
            "or a list/range of step numbers."
        )
    if isinstance(iterations, int):
        selected_iterations = [iterations]
    elif isinstance(iterations, range):
        selected_iterations = list(iterations)
    elif isinstance(iterations, list):
        selected_iterations = list(iterations)
    else:
        raise TypeError(
            'steps should be "last", "all", one step number, '
            "or a list/range of step numbers."
        )

    if not selected_iterations:
        raise ValueError("Select at least one step.")
    if not all(type(iteration) is int for iteration in selected_iterations):
        raise TypeError("steps should only contain integer step numbers.")
    invalid_iterations = [
        iteration
        for iteration in selected_iterations
        if iteration < 1
    ]
    if invalid_iterations:
        raise ValueError(
            "steps should contain positive step numbers. "
            f"Received {invalid_iterations}."
        )
    duplicate_iterations = sorted(
        iteration
        for iteration in set(selected_iterations)
        if selected_iterations.count(iteration) > 1
    )
    if duplicate_iterations:
        raise ValueError(
            "steps should not contain duplicate values. "
            f"Received duplicates: {duplicate_iterations}."
        )
    unavailable = [
        iteration for iteration in selected_iterations
        if iteration > last_iteration
    ]
    if unavailable:
        raise ValueError(
            f"steps cannot exceed the configured maximum of {last_iteration}. "
            f"Received {unavailable}."
        )
    return selected_iterations


def selected_iterations(iterations, last_iteration):
    parsed = validate_iterations(iterations, last_iteration)
    if parsed == "last":
        return [last_iteration]
    if parsed == "all":
        return list(range(1, last_iteration + 1))
    return list(parsed)


def last_iteration_for_run(run):
    """Return the number of completed steps within or outside a pooled execution."""
    pooled_run = getattr(run, "pooled_run", None)
    if pooled_run is not None:
        current = current_pooled_run_result(pooled_run)
        if current is not None:
            return current.current_iteration
    return int(run.parameters.run.n_steps)
