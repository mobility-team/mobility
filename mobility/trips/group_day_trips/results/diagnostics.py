"""Configured calibration, trip-count and trip-pattern diagnostics."""

import hashlib
import json
import math
from types import SimpleNamespace

import polars as pl
from mobility.runtime.assets.asset import Asset

from .assets.metric import Metric
from .assets.scoped_tables import ScopedRunTable


_VIEWS = {
    "calibration_loss": {
        "history", "expected_marginals", "observed_marginals", "comparison",
        "metric_losses", "total_loss", "marginal_losses", "total_loss_for_group", "summary",
    },
    "trip_pattern_entropy": {
        "history", "expected_distribution", "observed_distribution", "comparison",
        "expected_entropy", "observed_entropy", "summary",
    },
    "trip_count_distribution": {
        "history", "expected_distribution", "observed_distribution", "comparison",
        "total_loss", "summary",
    },
}
_HISTORY_COLUMNS = {
    "calibration_loss": ["total_loss", "trip_count_loss", "activity_loss", "distance_bin_loss", "time_bin_loss", "mode_loss"],
    "trip_pattern_entropy": ["observed_entropy"],
    "trip_count_distribution": ["trip_count_loss"],
}
_EXPECTED_FIELDS = {
    "calibration_loss": "calibration_plan_steps",
    "trip_pattern_entropy": "trip_pattern_distribution",
    "trip_count_distribution": "population_weighted_plan_steps",
}


def diagnostic(results, kind, *, view, steps="last", epsilon=None, group_columns=None, observed_plan_steps=None):
    """Plan one scoped diagnostic, retaining recorded history separately."""
    if view not in _VIEWS[kind]:
        raise ValueError(f"Unknown {kind} view {view!r}. Expected one of {sorted(_VIEWS[kind])}.")
    if view == "history" and (epsilon is not None or group_columns is not None or observed_plan_steps is not None):
        raise ValueError("Recorded diagnostic history does not accept epsilon, group_columns or observed_plan_steps.")
    if observed_plan_steps is not None and not isinstance(observed_plan_steps, (pl.DataFrame, Asset)):
        raise TypeError("observed_plan_steps must be a Polars DataFrame or an Asset.")
    if isinstance(observed_plan_steps, pl.DataFrame):
        observed_plan_steps = observed_plan_steps.clone()
    if observed_plan_steps is not None and view.startswith("expected_"):
        raise ValueError("Expected-only diagnostic views do not accept observed_plan_steps.")
    if group_columns is not None and (kind != "calibration_loss" or view not in {
        "comparison", "metric_losses", "total_loss_for_group",
    }):
        raise ValueError("group_columns is only available for calibration comparison and grouped loss views.")
    if view == "total_loss_for_group" and not group_columns:
        raise ValueError("total_loss_for_group requires group_columns.")
    if group_columns is not None:
        from mobility.trips.group_day_trips.evaluation.model_loss import LOSS_GROUP_COLUMNS

        if not isinstance(group_columns, (list, tuple)) or not all(isinstance(item, str) for item in group_columns):
            raise TypeError("group_columns must be a list or tuple of calibration dimensions.")
        if len(set(group_columns)) != len(group_columns) or set(group_columns) - set(LOSS_GROUP_COLUMNS):
            raise ValueError(f"group_columns must contain distinct values from {LOSS_GROUP_COLUMNS}.")
        group_columns = list(group_columns)
    if epsilon is not None and (not isinstance(epsilon, (int, float)) or isinstance(epsilon, bool)
                                or not math.isfinite(epsilon) or epsilon <= 0):
        raise ValueError("epsilon must be a positive finite number.")

    selected_steps = results.selected_iterations(steps)
    if view == "history":
        recorded = []
        for context in results.run_contexts:
            reader = getattr(getattr(context.run, "iterations", None), "read_diagnostic", None)
            if not callable(reader):
                recorded = []
                break
            for step in selected_steps:
                row = reader(step)
                if row is None:
                    recorded = []
                    break
                recorded.append({**row, "scenario": context.scenario,
                                 "sensitivity_case": context.sensitivity_case_id,
                                 "day_type": context.day_type, "replication": context.replication})
            if not recorded:
                break
        if recorded:
            columns = ["scenario", "sensitivity_case", "day_type", "replication", "step", *_HISTORY_COLUMNS[kind]]
            required = set(columns) - ({"trip_count_loss"} if kind == "calibration_loss" else set())
            if all(required <= row.keys() for row in recorded):
                digest = hashlib.sha256(json.dumps(recorded, sort_keys=True).encode()).hexdigest()
                frame = pl.DataFrame(recorded).select([name for name in columns if name in recorded[0]]).with_columns(
                    pl.col("step", "replication").cast(pl.Int32),
                )
                return Metric(
                    name=f"{kind}_history", results=results, dependencies=[],
                    query={"steps": tuple(selected_steps), "recorded_digest": digest},
                    compute=lambda: frame, selected_iterations=(), requires_simulation=False,
                )
        table = ScopedRunTable(results=results, table_name="iteration_metrics", iterations=steps)

        def compute_history():
            history = table.get()
            available = history.collect_schema().names()
            columns = ["scenario", "sensitivity_case", "day_type", "replication", "step"]
            columns.extend(name for name in _HISTORY_COLUMNS[kind] if name in available)
            if kind == "calibration_loss":
                required = set(_HISTORY_COLUMNS[kind]) - {"trip_count_loss"}
            else:
                required = set(_HISTORY_COLUMNS[kind])
            missing = required - set(available)
            if missing:
                raise ValueError(f"Recorded diagnostic history is missing columns: {sorted(missing)}.")
            return history.select(columns)

        return Metric(
            name=f"{kind}_history", results=results, dependencies=[table],
            planned_outputs=table.planned_outputs, query={"steps": tuple(selected_steps)},
            compute=compute_history, selected_iterations=selected_steps,
        )

    expected_only = view.startswith("expected_")
    needs_expected = not view.startswith("observed_")
    plan_steps = None if expected_only or observed_plan_steps is not None else ScopedRunTable(
        results=results, table_name="plan_steps", iterations=steps,
    )
    expected_assets = [
        getattr(context.run._get_expected_diagnostics_inputs(), _EXPECTED_FIELDS[kind])
        if needs_expected else None
        for context in results.run_contexts
    ]
    dependencies = ([plan_steps] if plan_steps is not None else []) + [
        asset for asset in expected_assets if asset is not None
    ]
    if isinstance(observed_plan_steps, Asset):
        dependencies.append(observed_plan_steps)
    override_hash = (hashlib.sha256(observed_plan_steps.serialize()).hexdigest()
                     if isinstance(observed_plan_steps, pl.DataFrame) else None)
    if kind == "trip_count_distribution" and needs_expected:
        dependencies.extend(survey for context in results.run_contexts for survey in context.run.surveys)
    planned_outputs = () if plan_steps is None else plan_steps.planned_outputs
    effective_epsilon = epsilon if epsilon is not None else (
        1e-12 if kind == "trip_pattern_entropy" else 1e-9
    )

    def compute():
        from mobility.trips.group_day_trips.evaluation.calibration_plan_steps import to_calibration_plan_steps
        from mobility.trips.group_day_trips.evaluation.model_entropy import ModelEntropy
        from mobility.trips.group_day_trips.evaluation.model_loss import ModelLoss
        from mobility.trips.group_day_trips.evaluation.model_trip_count_loss import ModelTripCountLoss
        from mobility.trips.group_day_trips.evaluation.trip_pattern_distribution import build_trip_pattern_distribution

        raw = None if plan_steps is None else plan_steps.get().collect(engine="streaming")
        override = observed_plan_steps.get() if isinstance(observed_plan_steps, Asset) else observed_plan_steps
        if override is not None:
            if isinstance(override, pl.DataFrame):
                override = override.lazy()
            if not isinstance(override, pl.LazyFrame):
                raise TypeError("observed_plan_steps must resolve to a Polars DataFrame or LazyFrame.")
            scope_columns = {"scenario", "sensitivity_case", "day_type", "replication", "step"}
            if scope_columns.intersection(override.collect_schema().names()):
                raise ValueError("observed_plan_steps must be an unscoped table; the same input is used for each requested scope.")
        frames = []
        for context, expected in zip(results.run_contexts, expected_assets):
            for step in selected_steps:
                scope = {
                    "scenario": context.scenario, "sensitivity_case": context.sensitivity_case_id,
                    "day_type": context.day_type, "replication": context.replication, "step": step,
                }
                observed = override
                if raw is not None:
                    condition = pl.all_horizontal(*(pl.col(name) == value for name, value in scope.items()))
                    observed = raw.filter(condition).lazy()
                    if observed.select(pl.len()).collect().item() == 0:
                        raise ValueError(f"No plan steps available for diagnostic scope {scope!r}.")
                if kind == "calibration_loss":
                    observed_asset = None if observed is None else SimpleNamespace(
                        get=lambda: observed if override is not None else to_calibration_plan_steps(observed)
                    )
                    calculator = ModelLoss(
                        expected_plan_steps=expected, observed_plan_steps=observed_asset,
                        epsilon=effective_epsilon,
                    )
                elif kind == "trip_pattern_entropy":
                    observed_asset = None if observed is None else SimpleNamespace(
                        get=lambda: build_trip_pattern_distribution(observed, epsilon=effective_epsilon).lazy()
                    )
                    calculator = ModelEntropy(
                        expected_plan_steps=expected, observed_plan_steps=observed_asset,
                        epsilon=effective_epsilon,
                    )
                else:
                    calculator = ModelTripCountLoss(
                        expected_plan_steps=expected.get() if expected is not None else pl.DataFrame().lazy(),
                        surveys=context.run.surveys,
                        is_weekday=context.day_type == "weekday", observed_plan_steps=observed,
                        epsilon=effective_epsilon,
                    )
                method = getattr(calculator, view)
                value = method(group_columns=group_columns) if group_columns is not None else method()
                if isinstance(value, dict):
                    value = pl.DataFrame([value])
                elif isinstance(value, (int, float)):
                    value = pl.DataFrame({view: [value]})
                frames.append(value.with_columns(*(pl.lit(item).alias(name) for name, item in scope.items())))
        return pl.concat(frames, how="diagonal_relaxed")

    return Metric(
        name=f"{kind}_{view}", results=results, dependencies=dependencies,
        planned_outputs=planned_outputs,
        query={"steps": tuple(selected_steps), "epsilon": effective_epsilon, "group_columns": group_columns,
               "observed_plan_steps_hash": override_hash,
               "runs": tuple((context.scenario_context.computational_identity(), context.day_type, context.replication)
                             for context in results.run_contexts)},
        compute=compute, selected_iterations=selected_steps,
        # An arbitrary asset may itself depend on a simulation; only a concrete
        # in-memory frame is guaranteed not to require one.
        requires_simulation=not expected_only and not isinstance(observed_plan_steps, pl.DataFrame),
    )
