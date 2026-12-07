"""Step selection and completed-step lookup for result requests."""

from mobility.trips.group_day_trips.core.pooled_run_result import current_pooled_run_result
from mobility.runtime.assets.resolver import get_current_asset_resolver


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
        resolver = get_current_asset_resolver()
        completed_steps = getattr(resolver, "completed_pooled_steps", {}) if resolver is not None else {}
        if id(pooled_run) in completed_steps:
            return completed_steps[id(pooled_run)]
        if hasattr(pooled_run, "_advance_pooled_run_step") and not getattr(pooled_run, "_is_running", False):
            return int(run.parameters.run.n_steps)
        return pooled_run.get().current_iteration
    return int(run.parameters.run.n_steps)


def validate_comparison_steps(model, reference_model, *, scenarios, reference_scenario,
                              reference_case, steps, pairs):
    """Reject comparisons that would substitute zero for an uncompleted step."""
    source_cases = {
        (item.name, item.sensitivity_case_id)
        for item in model.expanded_scenarios if item.name in scenarios
    }
    source_keys = {(scenario, case, left) for scenario, case in source_cases for left, _ in pairs}
    reference_keys = {(reference_scenario, case if reference_case is None else reference_case, right)
                      for _, case in source_cases for _, right in pairs}
    for label, owner, required in (("model", model, source_keys),
                                    ("reference", reference_model, reference_keys)):
        contexts = {(context.scenario, context.sensitivity_case_id, context.replication): context
                    for context in owner.run_contexts}
        for key in sorted(required):
            if key not in contexts:
                raise ValueError(f"The {label} comparison run {key!r} is unavailable.")
            completed = last_iteration_for_run(contexts[key].run)
            missing = [step for step in steps if step > completed]
            if missing:
                raise ValueError(
                    f"The {label} comparison run {key!r} has not completed requested steps {missing}; "
                    f"it completed {completed} steps."
                )
